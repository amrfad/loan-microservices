import { Injectable, Logger, OnModuleInit } from '@nestjs/common';
import { createKafkaClient } from '../common/kafka.provider';
import { v4 as uuid } from 'uuid';
import type { Producer, Consumer, Kafka } from 'kafkajs';

@Injectable()
export class LoanSaga implements OnModuleInit {
  private logger = new Logger('LoanSaga');
  private kafkaBroker = process.env.KAFKA_BROKER || 'kafka:9092';
  private kafka!: Kafka;
  private kafkaProducer!: Producer;
  private persistentConsumer!: Consumer;
  
  // Store pending promises for each applicationId
  private pendingEvents: Map<string, { 
    resolve: (value: any) => void; 
    reject: (reason: any) => void;
    timer?: NodeJS.Timeout;
  }> = new Map();

  async onModuleInit() {
    this.kafka = createKafkaClient([this.kafkaBroker]);
    
    // Initialize producer
    const kp = await import('../common/kafka.provider');
    this.kafkaProducer = await kp.createProducer(this.kafka);
    
    // Initialize persistent consumer for all event topics
    this.persistentConsumer = await kp.createConsumer(this.kafka, 'loan-core-saga-listener');
    await this.persistentConsumer.connect();
    
    const topics = ['kyc.completed', 'credit.checked', 'risk.checked', 'blacklist.checked'];
    for (const topic of topics) {
      await this.persistentConsumer.subscribe({ topic, fromBeginning: false });
      this.logger.log(`Subscribed to ${topic}`);
    }
    
    await this.persistentConsumer.run({
      eachMessage: async ({ topic, message }) => {
        const key = message.key?.toString();
        if (!key) return;
        
        this.logger.log(`Persistent consumer received ${topic} with key ${key}`);
        
        const pending = this.pendingEvents.get(key);
        if (pending) {
          try {
            const payload = JSON.parse(message.value!.toString());
            clearTimeout(pending.timer!);
            this.pendingEvents.delete(key);
            pending.resolve(payload);
          } catch (err) {
            clearTimeout(pending.timer!);
            this.pendingEvents.delete(key);
            pending.reject(err);
          }
        }
      }
    });
    
    this.logger.log('LoanSaga persistent consumer initialized');
  }

  private async waitForEvent(topic: string, applicationId: string, timeoutMs = 120000): Promise<any> {
    this.logger.log(`Waiting for ${topic} for ${applicationId}`);
    
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingEvents.delete(applicationId);
        reject(new Error(`Timeout waiting for ${topic} for ${applicationId}`));
      }, timeoutMs);
      
      this.pendingEvents.set(applicationId, {
        resolve,
        reject,
        timer
      });
    });
  }

  async execute(applyLoanDto: any) {
    const applicationId = applyLoanDto.applicationId || uuid();
    const maxRetries = 3;

    // ensure producer ready
    let retry = 0;
    while (!this.kafkaProducer && retry < 20) {
      await new Promise(r => setTimeout(r, 200));
      retry++;
    }
    if (!this.kafkaProducer) throw new Error('Kafka producer not available');

    // STEP 1: emit loan.requested
    await this.kafkaProducer.send({
      topic: 'loan.requested',
      messages: [{ key: applicationId, value: JSON.stringify({ applicationId, ...applyLoanDto }) }],
    });
    this.logger.log(`loan.requested emitted for ${applicationId}`);

    // Retry logic for waiting events
    let lastError: any;
    for (let attempt = 1; attempt <= maxRetries; attempt++) {
      try {
        this.logger.log(`Attempt ${attempt} to process loan ${applicationId}`);
        
        // Wait KYC
        const kyc = await this.waitForEvent('kyc.completed', applicationId, 120000);
        this.logger.log(`KYC result for ${applicationId}: ${kyc.kycStatus}`);

        if (kyc.kycStatus !== 'PASSED') {
          await this.kafkaProducer.send({
            topic: 'loan.cancelled',
            messages: [{ key: applicationId, value: JSON.stringify({ applicationId, reason: 'KYC_FAILED', cancelledAt: new Date().toISOString() }) }],
          });
          await this.kafkaProducer.send({
            topic: 'audit.logged',
            messages: [{ key: applicationId, value: JSON.stringify({ applicationId, eventName: 'loan.cancelled', payload: kyc, recordedAt: new Date().toISOString() }) }],
          });
          return { applicationId, status: 'REJECTED', reason: 'KYC_FAILED' };
        }

        // Wait Credit
        const credit = await this.waitForEvent('credit.checked', applicationId, 120000);
        this.logger.log(`Credit result for ${applicationId}: score=${credit.score}`);

        if (credit.decision === 'FAIL') {
          await this.kafkaProducer.send({
            topic: 'loan.cancelled',
            messages: [{ key: applicationId, value: JSON.stringify({ applicationId, reason: 'CREDIT_REJECT', cancelledAt: new Date().toISOString() }) }],
          });
          await this.kafkaProducer.send({
            topic: 'audit.logged',
            messages: [{ key: applicationId, value: JSON.stringify({ applicationId, eventName: 'loan.cancelled', payload: credit, recordedAt: new Date().toISOString() }) }],
          });
          return { applicationId, status: 'REJECTED', reason: 'CREDIT_FAIL' };
        }

        // Wait Risk
        const risk = await this.waitForEvent('risk.checked', applicationId, 120000);
        this.logger.log(`Risk result for ${applicationId}: ${risk.risk}`);

        // Wait Blacklist
        const blacklist = await this.waitForEvent('blacklist.checked', applicationId, 120000);
        this.logger.log(`Blacklist result for ${applicationId}: blacklisted=${blacklist.blacklisted}`);

        if (blacklist.blacklisted) {
          await this.kafkaProducer.send({
            topic: 'loan.cancelled',
            messages: [{ key: applicationId, value: JSON.stringify({ applicationId, reason: 'BLACKLISTED', cancelledAt: new Date().toISOString() }) }],
          });
          await this.kafkaProducer.send({
            topic: 'audit.logged',
            messages: [{ key: applicationId, value: JSON.stringify({ applicationId, eventName: 'compensation.blacklist', payload: blacklist, recordedAt: new Date().toISOString() }) }],
          });
          await this.kafkaProducer.send({
            topic: 'loan.rolledback',
            messages: [{ key: applicationId, value: JSON.stringify({ applicationId, rolledBackAt: new Date().toISOString() }) }],
          });

          return { applicationId, status: 'REJECTED', reason: 'BLACKLISTED' };
        }

        // If all passed
        await this.kafkaProducer.send({
          topic: 'loan.approved',
          messages: [{ key: applicationId, value: JSON.stringify({ applicationId, approvedAt: new Date().toISOString() }) }],
        });
        await this.kafkaProducer.send({
          topic: 'audit.logged',
          messages: [{ key: applicationId, value: JSON.stringify({ applicationId, eventName: 'loan.approved', payload: {}, recordedAt: new Date().toISOString() }) }],
        });

        return { applicationId, status: 'APPROVED' };
      } catch (err) {
        lastError = err;
        this.logger.error(`Attempt ${attempt} failed for ${applicationId}: ${err.message || err}`);
        if (attempt < maxRetries) {
          this.logger.log(`Retrying in 5s...`);
          await new Promise(resolve => setTimeout(resolve, 5000));
        }
      }
    }

    // If we get here, all retries failed
    this.logger.error(`Saga failed for ${applicationId} after ${maxRetries} attempts`);
    await this.kafkaProducer.send({
      topic: 'loan.cancelled',
      messages: [{ key: applicationId, value: JSON.stringify({ applicationId, reason: 'SAGA_ERROR', cancelledAt: new Date().toISOString(), error: String(lastError) }) }],
    });
    await this.kafkaProducer.send({
      topic: 'audit.logged',
      messages: [{ key: applicationId, value: JSON.stringify({ applicationId, eventName: 'saga.error', payload: String(lastError), recordedAt: new Date().toISOString() }) }],
    });
    return { applicationId, status: 'ERROR', message: String(lastError) };
  }
}
