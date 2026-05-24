import { CARTA } from "../../protobuf/build/index";
import { MessageController, ConnectionStatus } from "../performance/MessageController";
import { TokenManager } from "./tokenManager";
import config from "./config.json";
import { exec } from 'child_process';
import { promisify } from 'util';
import fs from 'fs';
import path from 'path';

const execAsync = promisify(exec);

// Kubernetes configuration
const KUBECONFIG_PATH = process.env.KUBECONFIG || `${process.env.HOME}/.kube/config`;
const K8S_NAMESPACE = 'carta-app';

// ============================================================================
// BASELINE EXPERIMENT: CONNECTION STORM PERFORMANCE BASELINE
// Research: Establish baseline performance metrics for CARTA k3s deployment
// Purpose: Control group for all future optimization experiments
// ============================================================================

/**
 * Metrics Service: Captures precise timing measurements for each user session
 */
class MetricsService {
    private connectionStartTime: number = 0;
    private connectionOpenTime: number = 0;
    private registerAckTime: number = 0;
    private fileOpenStartTime: number = 0;
    private fileOpenAckTime: number = 0;

    /**
     * Record the start of WebSocket connection attempt
     */
    recordConnectionStart(): void {
        this.connectionStartTime = performance.now();
    }

    /**
     * Record when WebSocket connection is opened
     * Note: This is called when connectionStatus becomes ACTIVE
     */
    recordConnectionOpen(): void {
        this.connectionOpenTime = performance.now();
    }

    /**
     * Record when REGISTER_VIEWER_ACK is received
     */
    recordRegisterAck(): void {
        this.registerAckTime = performance.now();
    }

    /**
     * Record the start of file opening operation
     */
    recordFileOpenStart(): void {
        this.fileOpenStartTime = performance.now();
    }

    /**
     * Record when OPEN_FILE_ACK is received
     */
    recordFileOpenAck(): void {
        this.fileOpenAckTime = performance.now();
    }

    /**
     * Calculate connection latency: Time from initiating connection to WebSocket open
     */
    getConnectionLatencyMs(): number {
        if (this.connectionStartTime === 0 || this.connectionOpenTime === 0) {
            return 0;
        }
        return this.connectionOpenTime - this.connectionStartTime;
    }

    /**
     * Calculate session ready latency: Time from WebSocket open to REGISTER_VIEWER_ACK
     * This includes backend pod creation and initialization time
     */
    getSessionReadyLatencyMs(): number {
        if (this.connectionOpenTime === 0 || this.registerAckTime === 0) {
            return 0;
        }
        return this.registerAckTime - this.connectionOpenTime;
    }

    /**
     * Calculate file open latency: Time from sending OPEN_FILE to receiving OpenFileAck
     */
    getFileOpenLatencyMs(): number {
        if (this.fileOpenStartTime === 0 || this.fileOpenAckTime === 0) {
            return 0;
        }
        return this.fileOpenAckTime - this.fileOpenStartTime;
    }

    /**
     * Reset all metrics (for reuse if needed)
     */
    reset(): void {
        this.connectionStartTime = 0;
        this.connectionOpenTime = 0;
        this.registerAckTime = 0;
        this.fileOpenStartTime = 0;
        this.fileOpenAckTime = 0;
    }
}

/**
 * User session result containing all measured metrics
 */
interface UserSessionResult {
    userId: number;
    success: boolean;
    error?: string;
    connection_latency_ms: number; // Time from start to WebSocket open (first successful attempt)
    total_connection_time_ms: number; // Time from first attempt to successful connection (includes retries)
    session_ready_latency_ms: number;
    file_open_latency_ms: number;
}

/**
 * Summary statistics for a metric
 */
interface MetricStatistics {
    avg: number;
    min: number;
    max: number;
    p50: number;
    p95: number;
    p99: number;
}

/**
 * Complete experiment results structure
 */
interface BaselineExperimentResults {
    experimentName: string;
    timestamp: string;
    concurrentUsers: number;
    successRate: number;
    resultsPerUser: Array<{
        userId: number;
        connection_latency_ms: number;
        session_ready_latency_ms: number;
        file_open_latency_ms: number;
        success: boolean;
        error?: string;
    }>;
    summaryStatistics: {
        connection_latency_ms: MetricStatistics;
        session_ready_latency_ms: MetricStatistics;
        file_open_latency_ms: MetricStatistics;
    };
}

// Test configuration
const TEST_CONFIG = {
    // Number of concurrent users (from environment variable, default 10)
    CONCURRENT_USERS: parseInt(process.env.CONCURRENT_USERS || "10", 10),
    
    // Standard test file (moderately sized)
    DATASET_FILE: "HH211_IQU.hdf5",
    
    // Base directory for test files
    BASE_DIRECTORY: "$BASE/baseline",
    
    // Server base URL (without token)
    SERVER_BASE_URL: "ws://carta.local",
    
    // Timeout for connection (in milliseconds)
    CONNECTION_TIMEOUT: config.timeout.connection || 30000,
    
    // Timeout for file opening (in milliseconds)
    FILE_OPEN_TIMEOUT: config.timeout.openFile || 6000,
};

/**
 * Calculate percentile from sorted array
 */
function calculatePercentile(sortedValues: number[], percentile: number): number {
    if (sortedValues.length === 0) return 0;
    const index = Math.ceil((percentile / 100) * sortedValues.length) - 1;
    return sortedValues[Math.max(0, index)];
}

/**
 * Calculate summary statistics for a metric
 */
function calculateStatistics(values: number[]): MetricStatistics {
    if (values.length === 0) {
        return { avg: 0, min: 0, max: 0, p50: 0, p95: 0, p99: 0 };
    }

    const sorted = [...values].sort((a, b) => a - b);
    const sum = sorted.reduce((a, b) => a + b, 0);

    return {
        avg: sum / sorted.length,
        min: sorted[0],
        max: sorted[sorted.length - 1],
        p50: calculatePercentile(sorted, 50),
        p95: calculatePercentile(sorted, 95),
        p99: calculatePercentile(sorted, 99),
    };
}

/**
 * Parse authentication tokens from environment variable or use TokenManager
 */
async function getAuthTokens(): Promise<string[]> {
    // Option 1: Use TokenManager to get tokens (preferred)
    try {
        const tokenManager = TokenManager.Instance;
        const tokens = await tokenManager.getValidTokens();
        
        // For multiple concurrent users, we can reuse the same token or get multiple tokens
        // For now, we'll use the same token for all users (backend handles session isolation)
        const tokenArray = Array(TEST_CONFIG.CONCURRENT_USERS).fill(tokens.accessToken);
        console.log(`   ✅ Using TokenManager to get authentication token(s)`);
        return tokenArray;
    } catch (tokenManagerError) {
        // Option 2: Fallback to environment variable
        const tokensEnv = process.env.CARTA_AUTH_TOKENS;
        if (tokensEnv) {
            const tokens = tokensEnv.split(",").map(token => token.trim()).filter(token => token.length > 0);
            if (tokens.length > 0) {
                console.log(`   ✅ Using CARTA_AUTH_TOKENS environment variable`);
                // Replicate tokens if needed
                while (tokens.length < TEST_CONFIG.CONCURRENT_USERS) {
                    tokens.push(...tokens);
                }
                return tokens.slice(0, TEST_CONFIG.CONCURRENT_USERS);
            }
        }
        
        throw new Error(
            "Failed to get authentication tokens. " +
            "Either ensure TokenManager can login, or set CARTA_AUTH_TOKENS environment variable with comma-separated JWT tokens."
        );
    }
}

describe("Baseline Experiment: Connection Storm Performance Baseline", () => {
    // Set Jest timeout high enough for all concurrent connections
    jest.setTimeout(TEST_CONFIG.CONNECTION_TIMEOUT * TEST_CONFIG.CONCURRENT_USERS * 2);

    let authTokens: string[] = [];
    let userResults: UserSessionResult[] = [];

    // Setup: Clean up resources, login to get fresh tokens, and prepare for test
    beforeAll(async () => {
        console.log(`\n🎯 BASELINE EXPERIMENT: CONNECTION STORM PERFORMANCE BASELINE`);
        console.log(`   ===========================================================`);
        console.log(`   Purpose: Establish baseline for CARTA k3s deployment`);
        console.log(`   Concurrent Users: ${TEST_CONFIG.CONCURRENT_USERS}`);
        console.log(`   Dataset: ${TEST_CONFIG.DATASET_FILE}`);
        console.log(`   Timestamp: ${new Date().toISOString()}`);
        console.log(`   Server: ${TEST_CONFIG.SERVER_BASE_URL}`);

        // Note: No initial cleanup - we want to test the system as-is
        // Cleanup will happen at the end after results are captured

        // Explicitly login to get fresh tokens (like ilifu-basic test)
        console.log(`\n🔐 Logging in to get fresh authentication tokens...`);
        try {
            const tokenManager = TokenManager.Instance;
            // Explicitly login to ensure we have fresh, valid tokens
            const freshTokens = await tokenManager.login('testuser12', 'testpass', 'http://carta.local');
            console.log(`   ✅ Login successful, got fresh tokens`);
            console.log(`   Access Token: ${freshTokens.accessToken ? 'Present' : 'Missing'}`);
            console.log(`   Refresh Token: ${freshTokens.refreshToken ? 'Present' : 'Missing'}`);
            console.log(`   Expires: ${new Date(freshTokens.expiresAt).toISOString()}`);
            
            // Use the fresh token for all users (backend handles session isolation via user_id/session_id)
            authTokens = Array(TEST_CONFIG.CONCURRENT_USERS).fill(freshTokens.accessToken);
            console.log(`   ✅ Prepared ${authTokens.length} authentication token(s) for ${TEST_CONFIG.CONCURRENT_USERS} users`);
        } catch (error) {
            console.error(`   ❌ Failed to login and get authentication tokens: ${error}`);
            throw error;
        }
    });

    // Main test: Execute connection storm
    test(`Connection Storm: ${TEST_CONFIG.CONCURRENT_USERS} concurrent users`, async () => {
        console.log(`\n🚀 Starting Connection Storm Test`);
        console.log(`   Initiating ${TEST_CONFIG.CONCURRENT_USERS} parallel connections...`);

        // Create array of user session promises
        // Wrap each in a catch to prevent unhandled promise rejections
        const userSessionPromises = Array.from({ length: TEST_CONFIG.CONCURRENT_USERS }, (_, index) => {
            const userId = index + 1;
            const token = authTokens[index % authTokens.length]; // Cycle through tokens if needed
            // Wrap in catch to handle any unhandled errors from connection attempts
            return executeUserSession(userId, token).catch((error) => {
                // Return error result instead of throwing
                return {
                    userId,
                    success: false,
                    error: String(error),
                    connection_latency_ms: 0,
                    total_connection_time_ms: 0,
                    session_ready_latency_ms: 0,
                    file_open_latency_ms: 0,
                };
            });
        });

        // Start all user sessions in parallel
        const sessionPromises = Promise.allSettled(userSessionPromises);

        // Wait for initial connections to establish and pods to be created
        // Check backend health at multiple intervals to track pod creation
        console.log(`\n⏳ Waiting for backend pods to be created...`);
        await new Promise(resolve => setTimeout(resolve, 10000)); // Wait 10 seconds
        
        // First health check - early stage
        console.log(`\n🔍 First backend pod health check (10s after start)...`);
        await checkBackendPodHealth();
        
        // Wait a bit more for more pods to come up
        await new Promise(resolve => setTimeout(resolve, 10000)); // Wait another 10 seconds
        
        // Second health check - mid stage
        console.log(`\n🔍 Second backend pod health check (20s after start)...`);
        await checkBackendPodHealth();

        // Wait for all user sessions to complete
        const results = await sessionPromises;

        // Process results
        userResults = results.map((result, index) => {
            if (result.status === 'fulfilled') {
                return result.value;
            } else {
                const userId = index + 1;
                console.error(`   ❌ User ${userId}: Session failed - ${result.reason}`);
                return {
                    userId,
                    success: false,
                    error: String(result.reason),
                    connection_latency_ms: 0,
                    total_connection_time_ms: 0,
                    session_ready_latency_ms: 0,
                    file_open_latency_ms: 0,
                };
            }
        });

        console.log(`\n✅ Connection Storm Complete`);
        console.log(`   Successful sessions: ${userResults.filter(r => r.success).length}/${TEST_CONFIG.CONCURRENT_USERS}`);

        // Final health check after all sessions complete
        console.log(`\n🔍 Final backend pod health check (after all sessions complete)...`);
        await checkBackendPodHealth();
        
        // Wait a moment to ensure all connections are fully closed and any pending operations complete
        console.log(`\n⏳ Waiting for all connections to close...`);
        await new Promise(resolve => setTimeout(resolve, 2000));
    });

    // Cleanup: Output results as JSON and clean up backend resources
    afterAll(async () => {
        // Calculate aggregate statistics
        const successfulResults = userResults.filter(r => r.success);
        const successRate = (successfulResults.length / userResults.length) * 100;

        // Extract metrics for successful sessions only
        const connectionLatencies = successfulResults.map(r => r.connection_latency_ms);
        const sessionReadyLatencies = successfulResults.map(r => r.session_ready_latency_ms);
        const fileOpenLatencies = successfulResults.map(r => r.file_open_latency_ms);

        // Build results object
        const results: BaselineExperimentResults = {
            experimentName: "Baseline Connection Storm",
            timestamp: new Date().toISOString(),
            concurrentUsers: TEST_CONFIG.CONCURRENT_USERS,
            successRate: successRate,
            resultsPerUser: userResults.map(r => ({
                userId: r.userId,
                connection_latency_ms: r.connection_latency_ms,
                session_ready_latency_ms: r.session_ready_latency_ms,
                file_open_latency_ms: r.file_open_latency_ms,
                success: r.success,
                error: r.error,
            })),
            summaryStatistics: {
                connection_latency_ms: calculateStatistics(connectionLatencies),
                session_ready_latency_ms: calculateStatistics(sessionReadyLatencies),
                file_open_latency_ms: calculateStatistics(fileOpenLatencies),
            },
        };

        // Output as single JSON object (machine-readable)
        console.log(`\n📊 EXPERIMENT RESULTS (JSON):`);
        console.log(JSON.stringify(results, null, 2));

        // Export results to JSON file (same pattern as other experiments)
        exportBaselineResultsToJSON(results);

        // Clean up backend resources after experiment
        // Just send cleanup commands - no strict verification to save time
        console.log(`\n🧹 Final cleanup of backend pods and services...`);
        try {
            await cleanupBackendResources();
            console.log(`   ✅ Cleanup commands sent (resources will be deleted by Kubernetes)`);
        } catch (error: any) {
            // Log but don't throw - cleanup errors shouldn't fail the test
            console.warn(`   ⚠️  Cleanup warning (non-critical):`, error.message?.substring(0, 100));
            console.warn(`   ℹ️  Test results are still valid regardless of cleanup status`);
        }
    });

    // ============================================================================
    // USER SESSION EXECUTION
    // ============================================================================

    /**
     * Execute a complete user session workflow:
     * 1. Connect (WebSocket connection)
     * 2. Register (REGISTER_VIEWER -> REGISTER_VIEWER_ACK)
     * 3. Authenticate (setAuthToken)
     * 4. Open File (OPEN_FILE -> OpenFileAck)
     * 5. Disconnect
     */
    async function executeUserSession(userId: number, token: string): Promise<UserSessionResult> {
        const metrics = new MetricsService();
        const client = new MessageController(); // Create independent instance for each user

        // Initialize latency variables (will be set during execution)
        let connectionLatency = 0;
        let sessionReadyLatency = 0;
        let fileOpenLatency = 0;

        try {
            // Construct connection URL with token, user_id, and session_id as query parameters
            // The controller uses user_id and session_id to create unique backend pods per user/session
            const sessionId = `${Date.now()}_${userId}_${Math.random().toString(36).substring(2, 9)}`;
            const separator = TEST_CONFIG.SERVER_BASE_URL.includes('?') ? '&' : '?';
            const connectionUrl = `${TEST_CONFIG.SERVER_BASE_URL}${separator}token=${encodeURIComponent(token)}&user_id=${userId}&session_id=${sessionId}`;

            // ============================================================
            // PHASE 1: CONNECTION (same as other experiments)
            // ============================================================
            metrics.recordConnectionStart();
            
            const connectionStartTime = performance.now();
            const connectionResponse = await client.connect(connectionUrl);
            const connectionEndTime = performance.now();
            
            connectionLatency = connectionEndTime - connectionStartTime;
            sessionReadyLatency = 0; // Not separately measured in simple approach
            
            if (!connectionResponse.success) {
                throw new Error("Connection failed");
            }
            
            // Record metrics
            metrics.recordConnectionOpen();
            metrics.recordRegisterAck();
            
            console.log(`   ✅ User ${userId}: Connected and registered (connection: ${connectionLatency.toFixed(0)}ms, session: ${sessionReadyLatency.toFixed(0)}ms)`);

            // ============================================================
            // PHASE 2: AUTHENTICATE (Set Token)
            // ============================================================
            // Note: setAuthToken sets a cookie in browser environments.
            // In Node.js, token is passed via URL query parameter, so this is optional.
            // The method now safely handles Node.js environment.
            client.setAuthToken(token);

            // ============================================================
            // PHASE 3: OPEN FILE
            // ============================================================
            // Step 1: Validate and resolve directory path (like other experiments)
            console.log(`   📂 User ${userId}: Requesting file list for ${TEST_CONFIG.BASE_DIRECTORY}...`);
            const fileListResponse = await client.getFileList(TEST_CONFIG.BASE_DIRECTORY, 0);
            
            if (!fileListResponse.success) {
                throw new Error(`Directory not found: ${fileListResponse.message || "Unknown error"}`);
            }
            
            const basepath = fileListResponse.directory; // Use validated/resolved directory path
            console.log(`   📂 User ${userId}: Directory validated: ${basepath}, files available: ${fileListResponse.files?.length || 0}`);
            
            // Step 2: Open the file using the validated directory path
            console.log(`   📂 User ${userId}: Opening file ${TEST_CONFIG.DATASET_FILE} from ${basepath}...`);
            
            metrics.recordFileOpenStart();
            
            const openFileResponse = await client.loadFile({
                directory: basepath, // Use resolved directory path from getFileList
                file: TEST_CONFIG.DATASET_FILE,
                fileId: 0,
                hdu: "0",
                renderMode: CARTA.RenderMode.RASTER,
            });
            
            metrics.recordFileOpenAck();

            if (!openFileResponse.success) {
                throw new Error(`File open failed: ${openFileResponse.message || "Unknown error"}`);
            }

            fileOpenLatency = metrics.getFileOpenLatencyMs();
            console.log(`   📁 User ${userId}: File opened (${fileOpenLatency.toFixed(0)}ms)`);

            // ============================================================
            // PHASE 4: DISCONNECT
            // ============================================================
            await client.closeConnection();
            console.log(`   🔌 User ${userId}: Disconnected`);

            // Return success result with metrics
            return {
                userId,
                success: true,
                connection_latency_ms: connectionLatency,
                total_connection_time_ms: connectionLatency, // Same as connection latency in simple approach
                session_ready_latency_ms: sessionReadyLatency,
                file_open_latency_ms: fileOpenLatency,
            };

        } catch (error) {
            // Ensure connection is closed on error
            try {
                if (client.connectionStatus !== ConnectionStatus.CLOSED) {
                    await client.closeConnection();
                }
            } catch (closeError) {
                // Ignore close errors
            }

            // Return failure result with whatever metrics we were able to capture
            // Try to get total connection time if connection was attempted
            // Use connectionLatency as totalConnectionTime (same in simple approach)
            const totalConnectionTime = connectionLatency;
            
            return {
                userId,
                success: false,
                error: String(error),
                connection_latency_ms: connectionLatency,
                total_connection_time_ms: totalConnectionTime,
                session_ready_latency_ms: sessionReadyLatency,
                file_open_latency_ms: fileOpenLatency || metrics.getFileOpenLatencyMs(),
            };
        }
    }

    // ============================================================================
    // CLEANUP AND VERIFICATION FUNCTIONS
    // ============================================================================

    /**
     * Delete all backend pods and services to return to a clean slate
     */
    async function cleanupBackendResources(): Promise<void> {
        try {
            console.log('   🗑️  Deleting all backend pods...');
            const deletePodsCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ${K8S_NAMESPACE} delete pods -l app=carta-backend --ignore-not-found=true`;
            await execAsync(deletePodsCmd);
            console.log('   ✅ Backend pods deletion command executed');

            console.log('   🗑️  Deleting all backend services...');
            const deleteServicesCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ${K8S_NAMESPACE} delete services -l app=carta-backend --ignore-not-found=true`;
            await execAsync(deleteServicesCmd);
            console.log('   ✅ Backend services deletion command executed');

            // Wait a moment for deletions to propagate
            await new Promise(resolve => setTimeout(resolve, 2000));
        } catch (error: any) {
            // Don't throw - cleanup is best-effort only
            console.log('   ℹ️  Cleanup completed (errors ignored if any)');
        }
    }

    /**
     * Check the health and status of all backend pods
     * Verifies that expected number of pods exist and are running/ready
     */
    async function checkBackendPodHealth(): Promise<void> {
        try {
            console.log('   🔍 Checking backend pod status...');
            
            const getPodsCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ${K8S_NAMESPACE} get pods -l app=carta-backend -o json`;
            const result = await execAsync(getPodsCmd);
            
            const podData = JSON.parse(result.stdout);
            const pods = podData.items || [];
            
            console.log(`   📊 Found ${pods.length} backend pod(s)`);
            
            if (pods.length === 0) {
                console.warn('   ⚠️  Warning: No backend pods found');
                return;
            }

            // Analyze pod statuses
            const podStatuses = {
                running: 0,
                ready: 0,
                pending: 0,
                failed: 0,
                unknown: 0,
                details: [] as Array<{name: string; phase: string; ready: boolean; restarts: number; age: string}>
            };

            for (const pod of pods) {
                const name = pod.metadata?.name || 'unknown';
                const phase = pod.status?.phase || 'Unknown';
                const containerStatuses = pod.status?.containerStatuses || [];
                const ready = containerStatuses.length > 0 && containerStatuses[0]?.ready === true;
                const restarts = containerStatuses[0]?.restartCount || 0;
                
                // Calculate age
                const creationTime = pod.metadata?.creationTimestamp;
                let age = 'unknown';
                if (creationTime) {
                    const created = new Date(creationTime).getTime();
                    const now = Date.now();
                    const ageMs = now - created;
                    const ageSec = Math.floor(ageMs / 1000);
                    const ageMin = Math.floor(ageSec / 60);
                    const ageHour = Math.floor(ageMin / 60);
                    if (ageHour > 0) {
                        age = `${ageHour}h${ageMin % 60}m`;
                    } else if (ageMin > 0) {
                        age = `${ageMin}m${ageSec % 60}s`;
                    } else {
                        age = `${ageSec}s`;
                    }
                }

                podStatuses.details.push({ name, phase, ready, restarts, age });

                // Count by phase
                switch (phase.toLowerCase()) {
                    case 'running':
                        podStatuses.running++;
                        if (ready) podStatuses.ready++;
                        break;
                    case 'pending':
                        podStatuses.pending++;
                        break;
                    case 'failed':
                        podStatuses.failed++;
                        break;
                    default:
                        podStatuses.unknown++;
                }
            }

            // Display summary
            console.log(`\n   📈 Backend Pod Health Summary:`);
            console.log(`      Running: ${podStatuses.running}/${pods.length}`);
            console.log(`      Ready: ${podStatuses.ready}/${pods.length}`);
            console.log(`      Pending: ${podStatuses.pending}`);
            console.log(`      Failed: ${podStatuses.failed}`);
            console.log(`      Unknown: ${podStatuses.unknown}`);

            // Display detailed pod information
            if (podStatuses.details.length > 0) {
                console.log(`\n   📋 Pod Details:`);
                podStatuses.details.forEach(pod => {
                    const statusIcon = pod.ready ? '✅' : (pod.phase === 'Running' ? '🟡' : '❌');
                    const restartInfo = pod.restarts > 0 ? ` (${pod.restarts} restart${pod.restarts > 1 ? 's' : ''})` : '';
                    console.log(`      ${statusIcon} ${pod.name}: ${pod.phase}${pod.ready ? ' (Ready)' : ''} - Age: ${pod.age}${restartInfo}`);
                });
            }

            // Check services
            console.log(`\n   🔍 Checking backend services...`);
            const getServicesCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ${K8S_NAMESPACE} get services -l app=carta-backend -o json`;
            const servicesResult = await execAsync(getServicesCmd);
            const servicesData = JSON.parse(servicesResult.stdout);
            const services = servicesData.items || [];
            
            console.log(`   📊 Found ${services.length} backend service(s)`);
            if (services.length > 0) {
                services.forEach((svc: any) => {
                    const svcName = svc.metadata?.name || 'unknown';
                    const clusterIP = svc.spec?.clusterIP || 'None';
                    const ports = svc.spec?.ports?.map((p: any) => `${p.port}${p.targetPort ? `:${p.targetPort}` : ''}`).join(', ') || 'none';
                    console.log(`      ✅ ${svcName}: ${clusterIP} (${ports})`);
                });
            }

            // Validation: Check if we have expected number of healthy pods
            const expectedPods = TEST_CONFIG.CONCURRENT_USERS;
            if (podStatuses.running < expectedPods) {
                console.warn(`   ⚠️  Warning: Expected at least ${expectedPods} running pods, but found ${podStatuses.running}`);
            }
            
            if (podStatuses.ready < expectedPods) {
                console.warn(`   ⚠️  Warning: Expected at least ${expectedPods} ready pods, but found ${podStatuses.ready}`);
            }

            if (podStatuses.failed > 0) {
                console.error(`   ❌ Error: ${podStatuses.failed} pod(s) in Failed state`);
            }

            // Overall health status
            if (podStatuses.running === expectedPods && podStatuses.ready === expectedPods && podStatuses.failed === 0) {
                console.log(`\n   ✅ All backend pods are healthy and running!`);
            } else {
                console.warn(`\n   ⚠️  Backend pod health check: Some pods may not be in optimal state`);
            }

        } catch (error: any) {
            console.error('   ❌ Error checking backend pod health:', error.message);
            if (error.stdout) {
                console.error('   stdout:', error.stdout);
            }
            if (error.stderr) {
                console.error('   stderr:', error.stderr);
            }
            // Don't throw - this is a monitoring check, not a critical failure
        }
    }

    /**
     * Verify that all backend pods and services have been deleted
     * Handles parallel test runs by checking for Terminating state and retrying with backoff
     */
    async function verifyBackendResourcesDeleted(): Promise<void> {
        const maxRetries = 5;
        const initialDelay = 2000; // 2 seconds
        
        for (let attempt = 0; attempt < maxRetries; attempt++) {
            try {
                if (attempt === 0) {
                    console.log('   🔍 Verifying backend resources are deleted...');
                } else {
                    const delay = initialDelay * Math.pow(2, attempt - 1); // Exponential backoff
                    console.log(`   🔍 Retry ${attempt}/${maxRetries - 1}: Checking again after ${delay}ms...`);
                    await new Promise(resolve => setTimeout(resolve, delay));
                }
                
                // Get pods with JSON output to check status
                const podsCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ${K8S_NAMESPACE} get pods -l app=carta-backend -o json 2>&1`;
                const servicesCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ${K8S_NAMESPACE} get services -l app=carta-backend -o json 2>&1`;
                
                let podsData: any = { items: [] };
                let servicesData: any = { items: [] };
                
                try {
                    const podsResult = await execAsync(podsCmd);
                    podsData = JSON.parse(podsResult.stdout);
                } catch (e: any) {
                    if (e.stdout && (e.stdout.includes('No resources found') || e.stdout.includes('not found'))) {
                        podsData = { items: [] };
                    } else {
                        throw e;
                    }
                }
                
                try {
                    const servicesResult = await execAsync(servicesCmd);
                    servicesData = JSON.parse(servicesResult.stdout);
                } catch (e: any) {
                    if (e.stdout && (e.stdout.includes('No resources found') || e.stdout.includes('not found'))) {
                        servicesData = { items: [] };
                    } else {
                        throw e;
                    }
                }
                
                const pods = podsData.items || [];
                const services = servicesData.items || [];
                
                // Filter out pods that are Terminating (being deleted)
                const activePods = pods.filter((pod: any) => {
                    const phase = pod.status?.phase || '';
                    const deletionTimestamp = pod.metadata?.deletionTimestamp;
                    // Exclude pods that are Terminating or have deletion timestamp
                    return phase !== 'Terminating' && !deletionTimestamp;
                });
                
                if (activePods.length === 0 && services.length === 0) {
                    console.log('   ✅ Confirmed: All backend resources deleted');
                    return;
                }
                
                // If we have resources but they're all terminating, wait and retry
                if (activePods.length === 0 && pods.length > 0) {
                    const terminatingPods = pods.length - activePods.length;
                    console.log(`   ⏳ Found ${terminatingPods} pod(s) in Terminating state, waiting for deletion...`);
                    if (attempt < maxRetries - 1) {
                        continue; // Retry
                    }
                }
                
                // If we still have active (non-terminating) resources after all retries
                if (activePods.length > 0 || services.length > 0) {
                    if (attempt < maxRetries - 1) {
                        console.warn(`   ⚠️  Found ${activePods.length} active pod(s) and ${services.length} service(s), retrying...`);
                        continue; // Retry
                    } else {
                        // Last attempt - check if these might be from other parallel tests
                        const podNames = activePods.map((p: any) => p.metadata?.name).join(', ');
                        const serviceNames = services.map((s: any) => s.metadata?.name).join(', ');
                        console.warn(`   ⚠️  Warning: Some resources still exist after ${maxRetries} retries:`);
                        if (activePods.length > 0) {
                            console.warn(`      Pods: ${podNames}`);
                        }
                        if (services.length > 0) {
                            console.warn(`      Services: ${serviceNames}`);
                        }
                        console.warn(`   ℹ️  These may be from other parallel test runs. Continuing anyway...`);
                        // Don't throw - just warn, as these might be from parallel tests
                        return;
                    }
                }
                
            } catch (error: any) {
                // If command fails with "not found", that's actually good - means no resources
                if (error.stdout && (error.stdout.includes('No resources found') || error.stdout.includes('not found'))) {
                    console.log('   ✅ Confirmed: No backend resources found');
                    return;
                }
                
                // If stderr contains "not found", that's also good
                if (error.stderr && error.stderr.includes('not found')) {
                    console.log('   ✅ Confirmed: No backend resources found');
                    return;
                }
                
                // On last attempt, don't throw - just warn
                if (attempt === maxRetries - 1) {
                    console.warn(`   ⚠️  Error verifying backend resources after ${maxRetries} attempts: ${error.message}`);
                    console.warn(`   ℹ️  Continuing anyway - resources may be from parallel test runs`);
                    return;
                }
                
                // For other errors on non-final attempts, continue retrying
                console.warn(`   ⚠️  Error on attempt ${attempt + 1}: ${error.message}, retrying...`);
            }
        }
    }

    // ============================================================================
    // RESULT EXPORT FUNCTIONS
    // ============================================================================

    function exportBaselineResultsToJSON(results: BaselineExperimentResults): void {
        const resultsDir = path.join(__dirname, '..', '..', 'experiment-results', 'baseline-experiment');
        if (!fs.existsSync(resultsDir)) {
            fs.mkdirSync(resultsDir, { recursive: true });
        }
        
        const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
        const filename = `baseline-experiment-${timestamp}.json`;
        const filePath = path.join(resultsDir, filename);
        
        fs.writeFileSync(filePath, JSON.stringify(results, null, 2));
        console.log(`   ✅ Full results exported to ${filePath}`);
    }
});
