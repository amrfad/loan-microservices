/**
 * Rate Limiting Test Script - Properly Designed
 * 
 * Test Cases:
 * 1. Global Rate Limit (100 requests/15 min)
 * 2. Loan Apply Rate Limit (5 requests/15 min) - RUN SEPARATELY
 * 
 * Usage:
 *   node test-rate-limiting.js              # Run Test 1 only
 *   node test-rate-limiting.js --test2     # Run Test 2 only
 * 
 * Prerequisites:
 *   - API Gateway running on http://localhost:3000
 *   - npm install axios
 *   - Run Test 1 and Test 2 SEPARATELY (after rate limit reset)
 */

const axios = require('axios');

const BASE_URL = 'http://localhost:3000';
const RATE_LIMIT_STATUS = 429;

// Helper function
async function makeRequest(method, endpoint) {
  try {
    const response = await axios({
      method: method,
      url: `${BASE_URL}${endpoint}`,
      validateStatus: () => true
    });
    return { status: response.status, data: response.data };
  } catch (error) {
    return { status: error.response?.status || 0, data: error.message };
  }
}

// Test 1: Global Rate Limit
async function testGlobalRateLimit() {
  console.log('\n' + '='.repeat(60));
  console.log('TEST 1: GLOBAL RATE LIMIT (100 requests / 15 minutes)');
  console.log('='.repeat(60));
  console.log('\n📋 This test sends 105 requests to /api/audit/*');
  console.log('📋 Expected: Rate limit triggered at request 101\n');

  let successCount = 0;
  let rateLimitedCount = 0;
  let firstRateLimitAt = 0;

  for (let i = 1; i <= 105; i++) {
    const result = await makeRequest('GET', `/api/audit/test${i}`);
    
    if (result.status === 200 || result.status === 404) {
      successCount++;
      process.stdout.write(`\rRequest ${i}: ✅ Success (${result.status})`);
    } else if (result.status === RATE_LIMIT_STATUS) {
      rateLimitedCount++;
      if (firstRateLimitAt === 0) {
        firstRateLimitAt = i;
        console.log(`\rRequest ${i}: ❌ RATE LIMITED (429) - Rate limit triggered!`);
        console.log(`   Response: ${JSON.stringify(result.data)}`);
      } else {
        process.stdout.write(`\rRequest ${i}: ❌ Rate Limited (429)`);
      }
    }
  }

  console.log('\n\n' + '-'.repeat(60));
  console.log('RESULTS:');
  console.log(`  ✅ Successful requests (before limit): ${successCount}`);
  console.log(`  ❌ Rate limited requests (429): ${rateLimitedCount}`);
  console.log(`  📍 First rate limit triggered at request: ${firstRateLimitAt}`);
  console.log('-'.repeat(60));

  if (firstRateLimitAt > 0 && firstRateLimitAt <= 101) {
    console.log('\n✅ PASS: Global rate limiting is working correctly!');
    return true;
  } else {
    console.log('\n❌ FAIL: Rate limiting not triggered as expected');
    return false;
  }
}

// Test 2: Loan Apply Rate Limit
async function testLoanApplyRateLimit() {
  console.log('\n' + '='.repeat(60));
  console.log('TEST 2: LOAN APPLY RATE LIMIT (5 requests / 15 minutes)');
  console.log('='.repeat(60));
  console.log('\n📋 This test sends 8 POST requests to /api/loans/apply');
  console.log('📋 Expected: Rate limit triggered at request 6 or earlier\n');
  console.log('⚠️  IMPORTANT: Run this test AFTER rate limit reset!');
  console.log('   Use: docker-compose restart api-gateway\n');

  let successCount = 0;
  let rateLimitedCount = 0;
  let firstRateLimitAt = 0;

  for (let i = 1; i <= 8; i++) {
    try {
      const response = await axios.post(
        `${BASE_URL}/api/loans/apply`,
        {
          customerId: `CUST${String(i).padStart(3, '0')}`,
          amount: 1000,
          tenure: 6
        },
        { validateStatus: () => true }
      );

      if (response.status === 200 || response.status === 201) {
        successCount++;
        console.log(`Request ${i}: ✅ Success (Status: ${response.status})`);
      } else if (response.status === RATE_LIMIT_STATUS) {
        rateLimitedCount++;
        if (firstRateLimitAt === 0) {
          firstRateLimitAt = i;
          console.log(`Request ${i}: ❌ RATE LIMITED (429) - Rate limit triggered!`);
          console.log(`   Response: ${JSON.stringify(response.data)}`);
        } else {
          process.stdout.write(`Request ${i}: ❌ Rate Limited\r`);
        }
      }
    } catch (error) {
      console.log(`Request ${i}: ❌ Error - ${error.message}`);
    }

    await new Promise(resolve => setTimeout(resolve, 100));
  }

  console.log('\n' + '-'.repeat(60));
  console.log('RESULTS:');
  console.log(`  ✅ Successful requests (before limit): ${successCount}`);
  console.log(`  ❌ Rate limited requests (429): ${rateLimitedCount}`);
  console.log(`  📍 First rate limit triggered at request: ${firstRateLimitAt}`);
  console.log('-'.repeat(60));

  if (firstRateLimitAt > 0 && firstRateLimitAt <= 6) {
    console.log('\n✅ PASS: Loan apply rate limiting is working correctly!');
    return true;
  } else {
    console.log('\n❌ FAIL: Rate limiting not triggered as expected');
    return false;
  }
}

// Main
async function runTests() {
  const args = process.argv.slice(2);
  const runTest2Only = args.includes('--test2');

  console.log('\n' + '█'.repeat(60));
  console.log('█  RATE LIMITING TEST - API GATEWAY');
  console.log('█'.repeat(60));
  console.log(`Base URL: ${BASE_URL}`);
  console.log(`Date: ${new Date().toISOString()}\n`);

  if (runTest2Only) {
    // Run only Test 2
    const test2 = await testLoanApplyRateLimit();
    console.log('\n' + '='.repeat(60));
    console.log('FINAL SUMMARY');
    console.log('='.repeat(60));
    console.log(`Test 2 (Loan Apply Rate Limit): ${test2 ? '✅ PASS' : '❌ FAIL'}`);
    console.log('='.repeat(60) + '\n');
  } else {
    // Run Test 1 only (default)
    const test1 = await testGlobalRateLimit();
    
    console.log('\n' + '='.repeat(60));
    console.log('INSTRUCTIONS FOR TEST 2');
    console.log('='.repeat(60));
    console.log('To run Test 2 (Loan Apply Rate Limit):');
    console.log('1. Reset rate limit: docker-compose restart api-gateway');
    console.log('2. Run: node test-rate-limiting.js --test2');
    console.log('='.repeat(60) + '\n');
    
    console.log('\n' + '='.repeat(60));
    console.log('FINAL SUMMARY');
    console.log('='.repeat(60));
    console.log(`Test 1 (Global Rate Limit): ${test1 ? '✅ PASS' : '❌ FAIL'}`);
    console.log('='.repeat(60) + '\n');
  }
}

// Check axios
try {
  require.resolve('axios');
} catch (e) {
  console.error('❌ ERROR: Please install axios: npm install axios');
  process.exit(1);
}

runTests().catch(err => {
  console.error('Fatal error:', err.message);
  process.exit(1);
});
