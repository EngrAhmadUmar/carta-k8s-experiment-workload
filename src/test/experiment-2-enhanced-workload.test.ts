import { CARTA } from "../../protobuf/build/index";
import { MessageController, ConnectionStatus } from "../performance/MessageController";
import { TokenManager } from "./tokenManager";
import { Stream } from "../performance/myClient";
import config from "./config.json";
import fs from 'fs';
import path from 'path';
import { promisify } from 'util';
import { exec } from 'child_process';

// Global type declaration for experiment results
declare global {
    var experiment2Results: EnhancedExperimentResults | undefined;
}

// ============================================================================
// EXPERIMENT 2: ENHANCED MULTI-PHASE SCIENTIFIC WORKFLOW
// Research: Optimizing Kubernetes Ingress for Diverse CARTA Workloads
// ============================================================================

// Enhanced action types for comprehensive workflow
type EnhancedActionType = 'CONNECTION' | 'FILE_OPEN' | 'SET_CURSOR' | 
    'GET_FILE_LIST' | 'SPATIAL_PROFILE' | 
    'SET_REGION' | 'REGION_STATS' | 'SPECTRAL_PROFILE' | 'HISTOGRAM' |
    'CONTOUR_GENERATION';

// User profile types
type UserProfile = 'explorer' | 'analyst' | 'power_user';

// Workflow phases
type WorkflowPhase = 1 | 2 | 3;

// Operation complexity levels
type OperationComplexity = 'light' | 'medium' | 'heavy';

// Enhanced action metrics
interface EnhancedActionMetrics {
    userId: number;
    actionType: EnhancedActionType;
    startTime: number;
    endTime: number;
    duration: number;
    success: boolean;
    error?: string;
    sessionId?: number;
    dataset?: string;
    phase: WorkflowPhase;
    userProfile: UserProfile;
    operationComplexity: OperationComplexity;
    cpuIntensive: boolean;
    dataTransferSize?: number;
}

// Enhanced user session metrics
interface EnhancedUserSessionMetrics {
    userId: number;
    sessionId: number;
    userProfile: UserProfile;
    connectionTime: number;
    fileOpenTime: number;
    totalActions: number;
    successfulActions: number;
    failedActions: number;
    averageActionLatency: number;
    p95ActionLatency: number;
    p99ActionLatency: number;
    actions: EnhancedActionMetrics[];
    phaseMetrics: {
        phase1Duration: number;
        phase2Duration: number;
        phase3Duration: number;
        phase1Actions: number;
        phase2Actions: number;
        phase3Actions: number;
    };
    operationCounts: {
        lightweight: number;
        medium: number;
        heavyweight: number;
    };
}

// Enhanced experiment results
interface EnhancedExperimentResults {
    experimentName: string;
    timestamp: string;
    duration: number;
    concurrentUsers: number;
    ingressController: 'traefik' | 'nginx';
    dataset: string;
    /** Declared run conditions for replication / paper traceability (cluster ingress must match sessionAffinity). */
    runMetadata: {
        replicateId: string;
        sessionAffinityDeclared: boolean;
        failoverEnabled: boolean;
        failoverDelayPercent: number;
        datasetDirectory: string;
        kubeconfigPath: string;
        runLabel?: string;
    };
    configuration: {
        serverUrl: string;
        testDuration: number;
        timeout: number;
    };
    performance: {
        totalActions: number;
        successfulActions: number;
        failedActions: number;
        successRate: number;
        averageLatency: number;
        minLatency: number;
        maxLatency: number;
        p50Latency: number;
        p95Latency: number;
        p99Latency: number;
    };
    userSessions: EnhancedUserSessionMetrics[];
    profileDistribution: {
        explorers: number;
        analysts: number;
        powerUsers: number;
    };
    operationBreakdown: {
        [key in EnhancedActionType]?: {
            count: number;
            successRate: number;
            avgLatency: number;
            p95Latency: number;
        };
    };
    phaseAnalysis: {
        phase1: { avgDuration: number; totalActions: number; };
        phase2: { avgDuration: number; totalActions: number; };
        phase3: { avgDuration: number; totalActions: number; };
    };
    failover?: {
        enabled: boolean;
        triggerTime?: number; // Time from test start when failover was triggered (ms)
        ingressPodDeleted: boolean;
        ingressDowntime?: number; // Time ingress pod was down (ms) - from deletion to new pod ready
        reconnectionAttempts?: number;
        reconnectionSuccesses?: number;
        recoveryTime?: number; // Time taken for system to recover (ms)
        connectionBehavior?: {
            connectionsActiveBeforeFailover: number;
            connectionsDroppedDuringDowntime: number;
            connectionsWithErrors: number;
            connectionStateChanges: Array<{
                timestamp: number; // Relative to failover trigger
                userId: number;
                fromStatus: string;
                toStatus: string;
                error?: string;
            }>;
        };
    };
}

// Test configuration
const TEST_CONFIG = {
    CONCURRENT_USERS: parseInt(process.env.CONCURRENT_USERS || "10", 10),
    TEST_DURATION_MS: 30 * 60 * 1000, // 30 minutes
    // Default: HD163296 FITS (performance/) — same science as HD163296 .hdf5; FITS may avoid the HDF5 raster/slicer crash. Fallback: HH211 @ $BASE/baseline.
    DATASET_FILE: process.env.DATASET_FILE || "HD163296_CO_2_1.fits",
    DATASET_DIRECTORY: process.env.DATASET_DIRECTORY || "$BASE/performance",
    INGRESS_CONTROLLER: (process.env.INGRESS_CONTROLLER || 'nginx') as 'nginx' | 'traefik',
    // URL configuration for different ingress controllers
    SERVER_BASE_URL: (() => {
        if (process.env.SERVER_BASE_URL) {
            return process.env.SERVER_BASE_URL;
        }
        const controller = process.env.INGRESS_CONTROLLER || 'nginx';
        if (controller === 'traefik') {
            return 'ws://carta-traefik.local'; // Traefik deployment
        } else {
            return 'ws://carta-nginx.local:32076'; // NGINX deployment
        }
    })(),
    SESSION_AFFINITY: process.env.SESSION_AFFINITY !== 'false',
    ENABLE_LOAD_BALANCING: true,
    
    // Failover experiment configuration
    ENABLE_FAILOVER: process.env.ENABLE_FAILOVER === 'true', // Enable failover test
    FAILOVER_DELAY_PERCENT: parseFloat(process.env.FAILOVER_DELAY_PERCENT || "50"), // Mid-test (50% of duration)

    /** ACK wait for SET_REGION; prevents Phase 2/3 hanging forever if backend never answers. */
    SET_REGION_ACK_TIMEOUT_MS: parseInt(process.env.SET_REGION_ACK_TIMEOUT_MS || '60000', 10),
    /** Initial raster tile wait; 0 = no timeout (not recommended under load). 40 users + HD163296 needs headroom. */
    RASTER_TILE_TIMEOUT_MS: parseInt(process.env.RASTER_TILE_TIMEOUT_MS || '600000', 10),
    
    // User profile distribution
    USER_PROFILES: {
        INTERACTIVE_EXPLORER: 0.4,    // 40%
        ANALYTICAL_SCIENTIST: 0.4,     // 40%
        COMPUTATIONAL_POWER_USER: 0.2  // 20%
    },
    
    // Phase duration ranges (minutes)
    PHASE_DURATIONS: {
        EXPLORATION: { min: 8, max: 12 },
        ANALYSIS: { min: 10, max: 15 },
        ADVANCED: { min: 7, max: 13 }
    },
    
    // Operation frequencies per user type
    OPERATION_RATES: {
        EXPLORER: {
            cursorMovements: 8,  // per minute
            tileRequests: 4,
            spatialProfiles: 2
        },
        ANALYST: {
            cursorMovements: 4,
            regions: 0.5,  // per minute
            statistics: 1,
            spectralProfiles: 0.8
        },
        POWER_USER: {
            contours: 0.3,  // per minute
            moments: 0.2,
            fitting: 0.15,
            pvDiagrams: 0.1
        }
    }
};

// ============================================================================
// UTILITY FUNCTIONS FOR KUBERNETES CLEANUP
// ============================================================================

const execAsync = promisify(exec);
const KUBECONFIG_PATH = process.env.KUBECONFIG || `${process.env.HOME}/.kube/config`;
const K8S_NAMESPACE = 'carta-app';
const RESULTS_DIR = path.join(__dirname, '..', '..', 'multi-node-results', 'experiment-2');

async function validateDatasetAvailability(serverUrl: string, datasetDirectory: string, datasetFile: string): Promise<void> {
    const preflightClient = new MessageController();
    try {
        const connectionResponse = await preflightClient.connect(serverUrl);
        if (!connectionResponse.success) {
            throw new Error("Preflight connection failed");
        }

        const fileListResponse = await preflightClient.getFileList(datasetDirectory, 0);
        if (!fileListResponse?.success) {
            throw new Error(`Dataset directory preflight failed for ${datasetDirectory}: ${fileListResponse?.message || 'Unknown error'}`);
        }

        const fileExists = (fileListResponse.files || []).some(file => file.name === datasetFile);
        if (!fileExists) {
            throw new Error(`Dataset file ${datasetFile} not found in ${datasetDirectory}`);
        }
    } finally {
        if (preflightClient.connectionStatus === ConnectionStatus.ACTIVE) {
            await preflightClient.closeConnection();
        }
    }
}

/**
 * Delete ingress controller pod to simulate failover
 */
/**
 * Check if ingress pod is ready
 */
async function checkIngressPodReady(controller: 'nginx' | 'traefik'): Promise<boolean> {
    try {
        let namespace = '';
        let labelSelector = '';
        
        if (controller === 'traefik') {
            namespace = 'kube-system';
            labelSelector = 'app.kubernetes.io/name=traefik';
        } else {
            namespace = 'ingress-nginx';
            labelSelector = 'app.kubernetes.io/component=controller';
        }
        
        const checkCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ${namespace} get pod -l ${labelSelector} -o jsonpath='{.items[0].status.conditions[?(@.type=="Ready")].status}'`;
        const result = (await execAsync(checkCmd)).stdout.trim();
        return result === 'True';
    } catch (error) {
        return false;
    }
}

/**
 * Monitor ingress pod recovery (time from deletion to new pod ready)
 */
async function monitorIngressRecovery(
    controller: 'nginx' | 'traefik',
    deletionTime: number,
    results: EnhancedExperimentResults
): Promise<void> {
    const maxWaitTime = 5 * 60 * 1000; // 5 minutes max
    const checkInterval = 1000; // Check every second
    const startTime = performance.now();
    
    console.log(`   ⏱️  Monitoring ingress pod recovery...`);
    
    while (performance.now() - startTime < maxWaitTime) {
        const isReady = await checkIngressPodReady(controller);
        
        if (isReady) {
            const recoveryTime = performance.now() - deletionTime;
            results.failover!.ingressDowntime = recoveryTime;
            console.log(`   ✅ Ingress pod recovered! Downtime: ${(recoveryTime / 1000).toFixed(2)}s`);
            return;
        }
        
        await new Promise(resolve => setTimeout(resolve, checkInterval));
    }
    
    // If we get here, pod didn't recover within max wait time
    const elapsed = performance.now() - deletionTime;
    results.failover!.ingressDowntime = elapsed;
    console.log(`   ⚠️  Ingress pod recovery timeout after ${(elapsed / 1000).toFixed(0)}s`);
}

async function triggerIngressFailover(): Promise<{ deletionTime: number; controller: 'nginx' | 'traefik' }> {
    try {
        const controller = TEST_CONFIG.INGRESS_CONTROLLER;
        let deleteCmd: string;
        let podName = '';
        
        if (controller === 'traefik') {
            // Get Traefik pod name dynamically
            const getPodCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n kube-system get pod -l app.kubernetes.io/name=traefik -o jsonpath='{.items[0].metadata.name}'`;
            podName = (await execAsync(getPodCmd)).stdout.trim();
            if (!podName) {
                throw new Error('Traefik pod not found');
            }
            deleteCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n kube-system delete pod ${podName}`;
            console.log(`\n   🔄 FAILOVER: Deleting Traefik pod: ${podName}`);
        } else {
            // Get NGINX pod name dynamically - try multiple label selectors
            const labelSelectors = [
                'app.kubernetes.io/component=controller', // ingress-nginx controller
                'app.kubernetes.io/name=ingress-nginx',
                'app=ingress-nginx',
                'component=controller'
            ];
            
            for (const selector of labelSelectors) {
                try {
                    const getPodCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ingress-nginx get pod -l ${selector} -o jsonpath='{.items[0].metadata.name}'`;
                    const result = (await execAsync(getPodCmd)).stdout.trim();
                    if (result) {
                        podName = result;
                        break;
                    }
                } catch (e) {
                    // Try next selector
                    continue;
                }
            }
            
            // If still not found, try getting any pod in the namespace
            if (!podName) {
                try {
                    const getAnyPodCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ingress-nginx get pods -o jsonpath='{.items[0].metadata.name}'`;
                    podName = (await execAsync(getAnyPodCmd)).stdout.trim();
                } catch (e) {
                    // Ignore
                }
            }
            
            if (!podName) {
                throw new Error('NGINX ingress pod not found in ingress-nginx namespace');
            }
            deleteCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ingress-nginx delete pod ${podName}`;
            console.log(`\n   🔄 FAILOVER: Deleting NGINX ingress pod: ${podName}`);
        }
        
        const deletionTime = performance.now();
        await execAsync(deleteCmd);
        console.log(`   ✅ Ingress pod deleted at ${new Date().toISOString()}`);
        console.log(`   📊 Monitoring pod recovery and reconnection behavior...`);
        
        return { deletionTime, controller };
    } catch (error: any) {
        console.error(`   ⚠️  Failed to trigger ingress failover:`, error.message);
        throw error;
    }
}

/**
 * Monitor reconnection behavior and connection state changes after failover
 */
function startReconnectionMonitoring(
    failoverTime: number,
    deletionTime: number,
    results: EnhancedExperimentResults,
    clients: MessageController[],
    experimentStartTime: number
): void {
    if (!results.failover || !results.failover.enabled || !results.failover.connectionBehavior) {
        return;
    }
    
    console.log(`   📊 Starting reconnection and connection behavior monitoring...`);
    
    // Track connection status before failover
    const preFailoverStatus = clients.map((client, index) => ({
        userId: index + 1,
        status: client.connectionStatus,
        wasActive: client.connectionStatus === ConnectionStatus.ACTIVE,
        connectionDropped: client.connectionDropped
    }));
    
    const activeBeforeFailover = preFailoverStatus.filter(s => s.wasActive).length;
    console.log(`   📈 Active connections before failover: ${activeBeforeFailover}/${clients.length}`);
    
    // Track which clients have reconnected
    const reconnectedClients = new Set<number>();
    const droppedClients = new Set<number>();
    const clientsWithErrors = new Set<number>();
    let monitoringStartTime = performance.now();
    let allRecovered = false;
    
    // Track previous status to detect reconnection attempts and state changes
    const previousStatus = clients.map(c => c.connectionStatus);
    const previousDropped = clients.map(c => c.connectionDropped);
    
    // Monitor connections for up to 5 minutes after failover
    const maxMonitoringDuration = 5 * 60 * 1000; // 5 minutes
    const checkInterval = 500; // Check every 500ms for more granular tracking
    let checkCount = 0;
    const maxChecks = Math.floor(maxMonitoringDuration / checkInterval);
    
    const monitoringInterval = setInterval(() => {
        checkCount++;
        const currentTime = performance.now();
        const timeSinceFailover = currentTime - monitoringStartTime;
        const timeSinceDeletion = currentTime - deletionTime;
        
        // Check each client's connection status
        let activeConnections = 0;
        let reconnectionAttemptsThisCheck = 0;
        
        clients.forEach((client, index) => {
            const userId = index + 1;
            const currentStatus = client.connectionStatus;
            const prevStatus = previousStatus[index];
            const wasActive = preFailoverStatus[index].wasActive;
            const currentDropped = client.connectionDropped;
            const prevDropped = previousDropped[index];
            
            // Track connection state changes
            if (prevStatus !== currentStatus || prevDropped !== currentDropped) {
                const stateChange = {
                    timestamp: timeSinceDeletion,
                    userId: userId,
                    fromStatus: ConnectionStatus[prevStatus] || 'UNKNOWN',
                    toStatus: ConnectionStatus[currentStatus] || 'UNKNOWN',
                    error: currentDropped && !prevDropped ? 'Connection dropped' : undefined
                };
                
                results.failover!.connectionBehavior!.connectionStateChanges.push(stateChange);
                
                // Log significant state changes
                if (wasActive && prevStatus === ConnectionStatus.ACTIVE && currentStatus !== ConnectionStatus.ACTIVE) {
                    console.log(`   ⚠️  User ${userId} connection dropped (${ConnectionStatus[currentStatus]}) at +${(timeSinceDeletion / 1000).toFixed(1)}s`);
                }
            }
            
            // Track dropped connections during downtime (only count once per user)
            // A connection is considered "dropped" if it was ACTIVE before failover and becomes non-ACTIVE
            // We check the transition to avoid counting the same user multiple times
            if (wasActive && prevStatus === ConnectionStatus.ACTIVE && currentStatus !== ConnectionStatus.ACTIVE && !droppedClients.has(userId)) {
                droppedClients.add(userId);
                results.failover!.connectionBehavior!.connectionsDroppedDuringDowntime = droppedClients.size;
            }
            
            // Track connections with errors (only count once per user, when error first occurs)
            // A connection has an error if connectionDropped flag transitions from false to true
            if (!prevDropped && currentDropped && !clientsWithErrors.has(userId)) {
                clientsWithErrors.add(userId);
                results.failover!.connectionBehavior!.connectionsWithErrors = clientsWithErrors.size;
            }
            
            // Count active connections
            if (currentStatus === ConnectionStatus.ACTIVE) {
                activeConnections++;
                
                // If this client was active before failover and is active now, it reconnected
                if (wasActive && !reconnectedClients.has(userId)) {
                    reconnectedClients.add(userId);
                    results.failover!.reconnectionSuccesses = reconnectedClients.size;
                    const reconnectTime = timeSinceDeletion;
                    console.log(`   ✅ User ${userId} reconnected at +${(reconnectTime / 1000).toFixed(1)}s (${reconnectedClients.size}/${activeBeforeFailover} recovered)`);
                }
            }
            
            // Track reconnection attempts: detect status changes from CLOSED to PENDING/ACTIVE
            // This counts each attempt (a user may attempt multiple times), which is intentional
            // to track retry behavior during failover recovery
            if (wasActive && prevStatus === ConnectionStatus.CLOSED && 
                (currentStatus === ConnectionStatus.PENDING || currentStatus === ConnectionStatus.ACTIVE)) {
                reconnectionAttemptsThisCheck++;
            }
            
            // Update previous status AFTER all checks to ensure we detect transitions correctly
            previousStatus[index] = currentStatus;
            previousDropped[index] = currentDropped;
        });
        
        // Count total reconnection attempts (this is total attempts, not unique users)
        // Multiple attempts per user are expected and tracked to understand retry behavior
        if (reconnectionAttemptsThisCheck > 0) {
            results.failover!.reconnectionAttempts = (results.failover!.reconnectionAttempts || 0) + reconnectionAttemptsThisCheck;
        }
        
        // Check if all previously active connections have recovered
        if (!allRecovered && activeBeforeFailover > 0) {
            const recoveredCount = reconnectedClients.size;
            if (recoveredCount >= activeBeforeFailover) {
                allRecovered = true;
                const recoveryTime = currentTime - (experimentStartTime + failoverTime);
                results.failover!.recoveryTime = recoveryTime;
                console.log(`   🎉 All connections recovered! Recovery time: ${(recoveryTime / 1000).toFixed(2)}s`);
            }
        }
        
        // Stop monitoring after max duration or if all recovered
        if (checkCount >= maxChecks || (allRecovered && timeSinceFailover > 30000)) {
            clearInterval(monitoringInterval);
            if (!allRecovered) {
                console.log(`   ⏱️  Monitoring stopped after ${(timeSinceFailover / 1000).toFixed(0)}s (${reconnectedClients.size}/${activeBeforeFailover} recovered)`);
                // Set recovery time to max monitoring duration if not all recovered
                if (!results.failover!.recoveryTime) {
                    results.failover!.recoveryTime = timeSinceFailover;
                }
            }
            
            // Log summary
            console.log(`   📊 Connection Behavior Summary:`);
            console.log(`      Active before failover: ${activeBeforeFailover}`);
            console.log(`      Dropped during downtime: ${droppedClients.size}`);
            console.log(`      With errors: ${clientsWithErrors.size}`);
            console.log(`      Reconnected: ${reconnectedClients.size}`);
            console.log(`      State changes tracked: ${results.failover!.connectionBehavior!.connectionStateChanges.length}`);
        }
    }, checkInterval);
}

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
        // Ignore errors if resources don't exist (already deleted)
        if (error.stdout && error.stdout.includes('NotFound')) {
            console.log('   ℹ️  Resources already deleted or not found');
        } else {
            console.error('   ⚠️  Error during cleanup:', error.message);
            throw error;
        }
    }
}

describe("Experiment 2: Enhanced Multi-Phase Scientific Workflow", () => {
    // Set Jest timeout based on concurrent users
    // 30 min test + extra time for pod creation and cleanup
    // With 50 users: ~45 min pod creation (1 per user) + 30 min test + 5 min cleanup = ~80 min total
    const timeoutMs = (TEST_CONFIG.CONCURRENT_USERS * 60 + 50) * 60 * 1000; // Users * 60s per pod creation + 50min buffer
    jest.setTimeout(Math.max(timeoutMs, 300 * 60 * 1000)); // Min 5 hours for safety
    
    let clients: MessageController[] = [];
    let results: EnhancedExperimentResults;
    let testServerUrl: string;
    let experimentStartTime: number;
    let experimentEndTime: number;
    let tokenManager: TokenManager;

    // Setup
    beforeAll(async () => {
        console.log(`\n🎯 EXPERIMENT 2: ENHANCED MULTI-PHASE SCIENTIFIC WORKFLOW`);
        console.log(`   ========================================================`);
        console.log(`   Research: Kubernetes Ingress for Diverse CARTA Workloads`);
        console.log(`   Ingress Controller: ${TEST_CONFIG.INGRESS_CONTROLLER.toUpperCase()}`);
        console.log(`   Server URL: ${TEST_CONFIG.SERVER_BASE_URL}`);
        console.log(
            `   Session affinity (declared): ${TEST_CONFIG.SESSION_AFFINITY ? 'on' : 'off'} — ingress must match this setting`
        );
        console.log(`   Concurrent Users: ${TEST_CONFIG.CONCURRENT_USERS}`);
        console.log(`   Test Duration: ${TEST_CONFIG.TEST_DURATION_MS / 60000} minutes`);
        console.log(`   Dataset: ${TEST_CONFIG.DATASET_FILE}`);
        console.log(`   User Profiles: Explorer (40%), Analyst (40%), Power User (20%)`);
        if (TEST_CONFIG.ENABLE_FAILOVER) {
            console.log(`   🔄 FAILOVER TEST: Enabled (will trigger at ${TEST_CONFIG.FAILOVER_DELAY_PERCENT}% of duration)`);
        }
        console.log(`   Timestamp: ${new Date().toISOString()}`);

        // Get authentication tokens
        console.log(`\n🔐 Getting fresh authentication tokens...`);
        tokenManager = TokenManager.Instance;
        const tokens = await tokenManager.getValidTokens();
        testServerUrl = `${TEST_CONFIG.SERVER_BASE_URL}/?token=${tokens.accessToken}`;
        console.log(`   Target: ${testServerUrl.substring(0, 60)}...`);
        console.log(`\n🧪 Preflight dataset validation...`);
        await validateDatasetAvailability(testServerUrl, TEST_CONFIG.DATASET_DIRECTORY, TEST_CONFIG.DATASET_FILE);
        console.log(`   ✅ Dataset available: ${TEST_CONFIG.DATASET_DIRECTORY}/${TEST_CONFIG.DATASET_FILE}`);

        // Initialize experiment results
        const replicateId =
            process.env.REPLICATE_ID ||
            process.env.EXP2_REPLICATE_ID ||
            '';
        const runLabel = process.env.EXPERIMENT_RUN_LABEL || undefined;

        results = {
            experimentName: "Experiment 2: Enhanced Multi-Phase Scientific Workflow",
            timestamp: new Date().toISOString(),
            duration: 0,
            concurrentUsers: TEST_CONFIG.CONCURRENT_USERS,
            ingressController: TEST_CONFIG.INGRESS_CONTROLLER,
            dataset: TEST_CONFIG.DATASET_FILE,
            runMetadata: {
                replicateId,
                sessionAffinityDeclared: TEST_CONFIG.SESSION_AFFINITY,
                failoverEnabled: TEST_CONFIG.ENABLE_FAILOVER,
                failoverDelayPercent: TEST_CONFIG.FAILOVER_DELAY_PERCENT,
                datasetDirectory: TEST_CONFIG.DATASET_DIRECTORY,
                kubeconfigPath: KUBECONFIG_PATH,
                ...(runLabel ? { runLabel } : {})
            },
            configuration: {
                serverUrl: testServerUrl,
                testDuration: TEST_CONFIG.TEST_DURATION_MS,
                timeout: config.timeout.concurrent
            },
            performance: {
                totalActions: 0,
                successfulActions: 0,
                failedActions: 0,
                successRate: 0,
                averageLatency: 0,
                minLatency: Number.MAX_SAFE_INTEGER,
                maxLatency: 0,
                p50Latency: 0,
                p95Latency: 0,
                p99Latency: 0
            },
            userSessions: [],
            profileDistribution: {
                explorers: 0,
                analysts: 0,
                powerUsers: 0
            },
            operationBreakdown: {},
            phaseAnalysis: {
                phase1: { avgDuration: 0, totalActions: 0 },
                phase2: { avgDuration: 0, totalActions: 0 },
                phase3: { avgDuration: 0, totalActions: 0 }
            },
            failover: {
                enabled: TEST_CONFIG.ENABLE_FAILOVER,
                ingressPodDeleted: false
            }
        };

        // Create MessageController instances for each user (new instances, not singleton)
        clients = Array(TEST_CONFIG.CONCURRENT_USERS).fill(null).map(() => new MessageController());

        experimentStartTime = performance.now();
    }, Math.max(
        config.timeout.concurrent * 4,
        parseInt(
            process.env.EXPERIMENT2_BEFORE_ALL_TIMEOUT_MS ||
                process.env.EXPERIMENT1_BEFORE_ALL_TIMEOUT_MS ||
                '900000',
            10
        )
    ));

    // Main experiment test
    test(`Multi-Phase Workflow: ${TEST_CONFIG.CONCURRENT_USERS} users for ${TEST_CONFIG.TEST_DURATION_MS / 60000} minutes`, async () => {
        console.log(`\n🚀 Starting Enhanced Multi-Phase Workflow Test`);
        console.log(`   Simulating realistic scientific analysis patterns...`);

        // Setup failover trigger if enabled
        let failoverTriggered = false;
        if (TEST_CONFIG.ENABLE_FAILOVER) {
            const failoverDelay = (TEST_CONFIG.TEST_DURATION_MS * TEST_CONFIG.FAILOVER_DELAY_PERCENT) / 100;
            console.log(`\n🔄 FAILOVER TEST ENABLED`);
            console.log(`   Will trigger ingress pod deletion at ${TEST_CONFIG.FAILOVER_DELAY_PERCENT}% of test duration (${(failoverDelay / 60000).toFixed(1)} min)`);
            
            // Initialize failover tracking
            results.failover!.reconnectionAttempts = 0;
            results.failover!.reconnectionSuccesses = 0;
            
            // Schedule failover trigger
            setTimeout(async () => {
                try {
                    const failoverTime = performance.now() - experimentStartTime;
                    console.log(`\n   ⚡ FAILOVER TRIGGER: ${(failoverTime / 60000).toFixed(2)} min into test`);
                    
                    // Initialize connection behavior tracking
                    results.failover!.connectionBehavior = {
                        connectionsActiveBeforeFailover: 0,
                        connectionsDroppedDuringDowntime: 0,
                        connectionsWithErrors: 0,
                        connectionStateChanges: []
                    };
                    
                    // Record connection status before failover
                    const activeConnections = clients.filter(c => c.connectionStatus === ConnectionStatus.ACTIVE);
                    results.failover!.connectionBehavior.connectionsActiveBeforeFailover = activeConnections.length;
                    console.log(`   📊 Active connections before failover: ${activeConnections.length}/${clients.length}`);
                    
                    // Trigger failover and get deletion time
                    const { deletionTime, controller } = await triggerIngressFailover();
                    results.failover!.triggerTime = failoverTime;
                    results.failover!.ingressPodDeleted = true;
                    failoverTriggered = true;
                    
                    // Start monitoring ingress pod recovery (async, don't await)
                    monitorIngressRecovery(controller, deletionTime, results).catch(err => {
                        console.error(`   ⚠️  Error monitoring ingress recovery:`, err.message);
                    });
                    
                    // Start monitoring reconnections and connection behavior after failover
                    startReconnectionMonitoring(failoverTime, deletionTime, results, clients, experimentStartTime);
                } catch (error: any) {
                    console.error(`   ❌ Failover trigger failed:`, error.message);
                    results.failover!.ingressPodDeleted = false;
                }
            }, failoverDelay);
        }

        // Execute concurrent user sessions (like experiment 1 - no timeout wrapper)
        const userSessionPromises = clients.map(async (client, index) => {
            // Add small stagger to avoid thundering herd effect (realistic user behavior)
            const staggerDelay = index * 100; // 100ms stagger per user
            await new Promise(resolve => setTimeout(resolve, staggerDelay));
            return await executeEnhancedUserSession(client, index + 1, testServerUrl);
        });

        // Wait for all user sessions to complete (like experiment 1)
        console.log(`\n⏳ Waiting for all ${TEST_CONFIG.CONCURRENT_USERS} user sessions to complete...`);
        const startWaitTime = Date.now();
        const sessionResults = await Promise.allSettled(userSessionPromises);
        
        // Extract successful sessions and log failures
        const userSessions: EnhancedUserSessionMetrics[] = [];
        sessionResults.forEach((result, index) => {
            if (result.status === 'fulfilled') {
                userSessions.push(result.value);
            } else {
                console.log(`   ❌ User ${index + 1}: Session failed - ${result.reason}`);
                // Create a failed session record
                userSessions.push({
                    userId: index + 1,
                    sessionId: 0,
                    userProfile: 'explorer',
                    connectionTime: 0,
                    fileOpenTime: 0,
                    totalActions: 0,
                    successfulActions: 0,
                    failedActions: 1,
                    averageActionLatency: 0,
                    p95ActionLatency: 0,
                    p99ActionLatency: 0,
                    actions: [],
                    phaseMetrics: {
                        phase1Duration: 0,
                        phase2Duration: 0,
                        phase3Duration: 0,
                        phase1Actions: 0,
                        phase2Actions: 0,
                        phase3Actions: 0
                    },
                    operationCounts: {
                        lightweight: 0,
                        medium: 0,
                        heavyweight: 0
                    }
                });
            }
        });
        
        const waitDuration = ((Date.now() - startWaitTime) / 1000 / 60).toFixed(1);
        console.log(`   ✅ All sessions completed (${waitDuration} min wait time)`);
        results.userSessions = userSessions;

        // Calculate metrics
        calculateEnhancedMetrics(results);

        experimentEndTime = performance.now();
        results.duration = experimentEndTime - experimentStartTime;

        // Log results
        logEnhancedResults(results);

        // Store for export
        (global as any).experiment2Results = results;

        // Assertions (disable for replicate matrices: export EXPERIMENT_STRICT_ASSERTIONS=false)
        expect(results.userSessions.length).toBe(TEST_CONFIG.CONCURRENT_USERS);
        if (process.env.EXPERIMENT_STRICT_ASSERTIONS !== 'false') {
            expect(results.performance.successRate).toBeGreaterThan(85); // 85% minimum for diverse workload
            expect(results.performance.p95Latency).toBeLessThan(120000); // P95 under 2min (accounts for timeouts)
        }
        expect(results.profileDistribution.explorers).toBeGreaterThan(0);
        expect(results.profileDistribution.analysts).toBeGreaterThan(0);
        // Power user is 20% per user (random); with small N, 0 power users is common (~33% at n=5).
        if (TEST_CONFIG.CONCURRENT_USERS >= 15) {
            expect(results.profileDistribution.powerUsers).toBeGreaterThan(0);
        }

    }); // No timeout - let test run naturally to completion

    // Cleanup
    afterAll(async () => {
        console.log(`\n🧹 Experiment 2 Cleanup: Closing ${TEST_CONFIG.CONCURRENT_USERS} connections...`);
        
        const cleanupPromises = clients.map(async (client, index) => {
            try {
                await client.closeConnection();
                console.log(`   🔌 User ${index + 1}: Disconnected`);
            } catch (error) {
                console.log(`   ⚠️ User ${index + 1}: Cleanup error - ${error}`);
            }
        });

        await Promise.all(cleanupPromises);
        
        console.log(`   ✅ All ${TEST_CONFIG.CONCURRENT_USERS} connections cleaned up`);
        
        if (results && results.duration) {
            console.log(`\n🎉 Experiment 2 Complete: Enhanced Multi-Phase Workflow!`);
            console.log(`   Duration: ${(results.duration / 1000 / 60).toFixed(2)} minutes`);
            console.log(`   Success Rate: ${results.performance.successRate.toFixed(1)}%`);
            console.log(`   P99 Latency: ${results.performance.p99Latency.toFixed(2)}ms`);
        } else {
            console.log(`\n⚠️  Experiment 2 ended early (test failed before completion)`);
        }

        // Export results
        if ((global as any).experiment2Results) {
            exportEnhancedResults((global as any).experiment2Results);
        }

        // Clean up backend resources after experiment
        console.log(`\n🧹 Final cleanup of backend pods and services...`);
        try {
            await cleanupBackendResources();
            console.log(`   ✅ Cleanup commands sent (resources will be deleted by Kubernetes)`);
        } catch (error: any) {
            // Log but don't throw - cleanup errors shouldn't fail the test
            console.warn(`   ⚠️  Cleanup warning: ${error.message}`);
            console.warn(`   ℹ️  This is non-critical - test results are still valid`);
        }
    });

    // ========================================================================
    // HELPER FUNCTIONS
    // ========================================================================

    /**
     * Assign user profile based on configured distribution
     */
    function assignUserProfile(userId: number): UserProfile {
        const rand = Math.random();
        
        if (rand < TEST_CONFIG.USER_PROFILES.INTERACTIVE_EXPLORER) {
            results.profileDistribution.explorers++;
            return 'explorer';
        } else if (rand < TEST_CONFIG.USER_PROFILES.INTERACTIVE_EXPLORER + TEST_CONFIG.USER_PROFILES.ANALYTICAL_SCIENTIST) {
            results.profileDistribution.analysts++;
            return 'analyst';
        } else {
            results.profileDistribution.powerUsers++;
            return 'power_user';
        }
    }

    /**
     * Wrap an async operation with a timeout
     */
    async function withTimeout<T>(
        operation: Promise<T>,
        timeoutMs: number,
        operationName: string,
        userId: number
    ): Promise<T> {
        const timeoutPromise = new Promise<T>((_, reject) => {
            setTimeout(() => {
                reject(new Error(`${operationName} timeout after ${timeoutMs}ms for user ${userId}`));
            }, timeoutMs);
        });
        
        return Promise.race([operation, timeoutPromise]);
    }

    /**
     * Calculate phase duration for user profile
     */
    function calculatePhaseDuration(phase: 'EXPLORATION' | 'ANALYSIS' | 'ADVANCED'): number {
        const range = TEST_CONFIG.PHASE_DURATIONS[phase];
        const minutes = range.min + Math.random() * (range.max - range.min);
        return minutes * 60 * 1000; // Convert to milliseconds
    }

    /**
     * Execute enhanced user session with 3-phase workflow
     */
    async function executeEnhancedUserSession(
        client: MessageController, 
        userId: number, 
        baseServerUrl: string
    ): Promise<EnhancedUserSessionMetrics> {
        
        const userProfile = assignUserProfile(userId);
        
        const session: EnhancedUserSessionMetrics = {
            userId,
            sessionId: 0,
            userProfile,
            connectionTime: 0,
            fileOpenTime: 0,
            totalActions: 0,
            successfulActions: 0,
            failedActions: 0,
            averageActionLatency: 0,
            p95ActionLatency: 0,
            p99ActionLatency: 0,
            actions: [],
            phaseMetrics: {
                phase1Duration: 0,
                phase2Duration: 0,
                phase3Duration: 0,
                phase1Actions: 0,
                phase2Actions: 0,
                phase3Actions: 0
            },
            operationCounts: {
                lightweight: 0,
                medium: 0,
                heavyweight: 0
            }
        };

        let postConnection = false;
        let fileOpenStart = 0;

        try {
            console.log(`   👤 User ${userId}: Profile = ${userProfile.toUpperCase()}`);

            // Create user-specific URL with unique session ID
            let userSpecificUrl = baseServerUrl;
            if (TEST_CONFIG.ENABLE_LOAD_BALANCING) {
                // Ensure unique session ID: timestamp + userId + random component
                const sessionId = `${Date.now()}_${userId}_${Math.random().toString(36).substring(2, 9)}`;
                
                // Robust URL construction: check if baseServerUrl already has query params
                const separator = baseServerUrl.includes('?') ? '&' : '?';
                userSpecificUrl = `${baseServerUrl}${separator}user_id=${userId}&session_id=${sessionId}`;
                
                // Log user-specific URL for debugging (first 5 users only to avoid spam)
                if (userId <= 5) {
                    console.log(`   🔗 User ${userId}: Connecting to ${userSpecificUrl.substring(0, 100)}...`);
                }
                
                // Log all user connections for pod creation verification
                console.log(`   🔗 User ${userId}: user_id=${userId}, session_id=${sessionId.substring(0, 30)}...`);
            } else {
                console.log(`   ⚠️  User ${userId}: Load balancing DISABLED - all users will share the same pod!`);
            }

            // CONNECTION
            const connectionStart = performance.now();
            const connectionResponse = await client.connect(userSpecificUrl);
            const connectionEnd = performance.now();
            
            session.connectionTime = connectionEnd - connectionStart;
            session.sessionId = connectionResponse.sessionId;

            if (!connectionResponse.success) {
                throw new Error("Connection failed");
            }

            recordAction(session, {
                userId,
                actionType: 'CONNECTION',
                startTime: connectionStart - experimentStartTime,
                endTime: connectionEnd - experimentStartTime,
                duration: session.connectionTime,
                success: true,
                sessionId: session.sessionId,
                phase: 1,
                userProfile,
                operationComplexity: 'light',
                cpuIntensive: false
            });
            postConnection = true;

            console.log(`   ✅ User ${userId}: Connected (${session.connectionTime.toFixed(0)}ms)`);

            // FILE OPENING
            console.log(`   📂 User ${userId}: Requesting file list... (connection status: ${client.checkConnectionStatus()})`);
            fileOpenStart = performance.now();
            const fileListResponse = await client.getFileList(TEST_CONFIG.DATASET_DIRECTORY, 0);
            console.log(`   📂 User ${userId}: Got file list, success=${fileListResponse.success}, directory: ${fileListResponse.directory}, files: ${fileListResponse.files?.length || 0}`);
            const basepath = fileListResponse.directory;
            
            console.log(`   📂 User ${userId}: Loading file ${TEST_CONFIG.DATASET_FILE} from ${basepath}...`);
            const openFileResponse = await client.loadFile({
                directory: basepath, // Use directly, no concatenation (like experiment-1)
                file: TEST_CONFIG.DATASET_FILE,
                fileId: 0,
                hdu: "0",
                renderMode: CARTA.RenderMode.RASTER
            });
            console.log(`   📂 User ${userId}: File load response - success=${openFileResponse.success}, fileId=${openFileResponse.fileId}, requesting initial tiles...`);
            const fileOpenEnd = performance.now();
            
            session.fileOpenTime = fileOpenEnd - fileOpenStart;

            // Request initial raster tiles (required before backend sends them)
            client.addRequiredTiles({
                fileId: 0,
                compressionQuality: 11,
                compressionType: CARTA.CompressionType.ZFP,
                tiles: [0, 1, 2, 3, 4] // Request first 5 tiles
            });
            console.log(`   📂 User ${userId}: Requested initial tiles, waiting for raster tiles...`);
            
            // RasterTileData Stream() needs InputNum>=3 (sync + tile split in myClient). Pass `client` — Instance is wrong for concurrent users.
            const rasterPromise = Stream(CARTA.RasterTileData, 3, client);
            if (TEST_CONFIG.RASTER_TILE_TIMEOUT_MS > 0) {
                await withTimeout(
                    rasterPromise,
                    TEST_CONFIG.RASTER_TILE_TIMEOUT_MS,
                    'Raster tile sync',
                    userId
                );
            } else {
                await rasterPromise;
            }

            recordAction(session, {
                userId,
                actionType: 'FILE_OPEN',
                startTime: fileOpenStart - experimentStartTime,
                endTime: fileOpenEnd - experimentStartTime,
                duration: session.fileOpenTime,
                success: true,
                dataset: TEST_CONFIG.DATASET_FILE,
                phase: 1,
                userProfile,
                operationComplexity: 'light',
                cpuIntensive: false
            });

            console.log(`   📁 User ${userId}: File opened (${session.fileOpenTime.toFixed(0)}ms)`);

            // PHASE 1: Data Exploration
            await executePhase1Exploration(client, userId, session, userProfile);

            // PHASE 2: Scientific Analysis
            await executePhase2Analysis(client, userId, session, userProfile);

            // PHASE 3: Advanced Operations
            await executePhase3Advanced(client, userId, session, userProfile);

            console.log(`   ✅ User ${userId}: Session complete (${session.totalActions} actions)`);

        } catch (error) {
            console.log(`   ❌ User ${userId}: Session error - ${error}`);
            const errorTime = performance.now();
            const errMsg = error instanceof Error ? error.message : 'Unknown error';
            recordAction(session, {
                userId,
                actionType: postConnection ? 'FILE_OPEN' : 'CONNECTION',
                startTime: postConnection
                    ? fileOpenStart - experimentStartTime
                    : errorTime - experimentStartTime,
                endTime: errorTime - experimentStartTime,
                duration: postConnection ? errorTime - fileOpenStart : 0,
                success: false,
                error: errMsg,
                phase: 1,
                userProfile,
                operationComplexity: 'light',
                cpuIntensive: false
            });
        }

        // Calculate session metrics
        calculateSessionMetrics(session);
        return session;
    }

    /**
     * PHASE 1: Data Exploration (8-12 minutes)
     */
    async function executePhase1Exploration(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile
    ): Promise<void> {
        const phaseStart = performance.now();
        const phaseDuration = calculatePhaseDuration('EXPLORATION');
        const phaseEnd = Date.now() + phaseDuration;

        console.log(`   🔍 User ${userId}: Phase 1 - Data Exploration (${(phaseDuration / 60000).toFixed(1)} min)`);
        const phaseStartTime = Date.now();
        let lastProgressLog = Date.now();
        let actionCount = 0;

        while (Date.now() < phaseEnd) {
            // Progress heartbeat every 2 minutes
            if (Date.now() - lastProgressLog > 120000) {
                const elapsed = ((Date.now() - phaseStartTime) / 60000).toFixed(1);
                const remaining = ((phaseEnd - Date.now()) / 60000).toFixed(1);
                console.log(`   📊 User ${userId}: Phase 1 progress - ${elapsed} min elapsed, ${remaining} min remaining, ${actionCount} actions`);
                lastProgressLog = Date.now();
            }
            try {
                if (userProfile === 'explorer') {
                    // High-frequency cursor movements and tile requests
                    await executeCursorMovement(client, userId, session, userProfile, 1);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 7000 / TEST_CONFIG.OPERATION_RATES.EXPLORER.cursorMovements));
                    
                    if (Math.random() < 0.5) {
                        await executeGetFileList(client, userId, session, userProfile, 1);
                        actionCount++;
                        await new Promise(resolve => setTimeout(resolve, 5000));
                    }

                } else if (userProfile === 'analyst') {
                    // Moderate cursor movements with spatial profiles
                    await executeCursorMovement(client, userId, session, userProfile, 1);
                    await new Promise(resolve => setTimeout(resolve, 15000 / TEST_CONFIG.OPERATION_RATES.ANALYST.cursorMovements));
                    
                    if (Math.random() < 0.3) {
                        await executeSpatialProfile(client, userId, session, userProfile, 1);
                        await new Promise(resolve => setTimeout(resolve, 30000 / TEST_CONFIG.OPERATION_RATES.EXPLORER.spatialProfiles));
                    }

                } else { // power_user
                    // Basic setup, preparing for heavy operations
                    await executeCursorMovement(client, userId, session, userProfile, 1);
                    await executeGetFileList(client, userId, session, userProfile, 1);
                    await new Promise(resolve => setTimeout(resolve, 20000));
                }

            } catch (error) {
                console.log(`   ⚠️ User ${userId}: Phase 1 error - ${error}`);
            }
        }

        session.phaseMetrics.phase1Duration = performance.now() - phaseStart;
        session.phaseMetrics.phase1Actions = session.actions.filter(a => a.phase === 1).length;
        console.log(`   ✓ User ${userId}: Phase 1 complete (${session.phaseMetrics.phase1Actions} actions)`);
    }

    /**
     * PHASE 2: Scientific Analysis (10-15 minutes)
     */
    async function executePhase2Analysis(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile
    ): Promise<void> {
        const phaseStart = performance.now();
        const phaseDuration = calculatePhaseDuration('ANALYSIS');
        const phaseEnd = Date.now() + phaseDuration;

        console.log(`   📊 User ${userId}: Phase 2 - Scientific Analysis (${(phaseDuration / 60000).toFixed(1)} min)`);
        const phaseStartTime = Date.now();
        let lastProgressLog = Date.now();
        let actionCount = 0;

        while (Date.now() < phaseEnd) {
            // Progress heartbeat every 2 minutes
            if (Date.now() - lastProgressLog > 120000) {
                const elapsed = ((Date.now() - phaseStartTime) / 60000).toFixed(1);
                const remaining = ((phaseEnd - Date.now()) / 60000).toFixed(1);
                console.log(`   📊 User ${userId}: Phase 2 progress - ${elapsed} min elapsed, ${remaining} min remaining, ${actionCount} actions`);
                lastProgressLog = Date.now();
            }
            try {
                if (userProfile === 'explorer') {
                    // Light region statistics
                    if (Math.random() < 0.2) {
                        await executeRegionCreation(client, userId, session, userProfile, 2);
                        actionCount++;
                        await executeRegionStatistics(client, userId, session, userProfile, 2);
                        actionCount++;
                    }
                    await executeCursorMovement(client, userId, session, userProfile, 2);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 10000));

                } else if (userProfile === 'analyst') {
                    // Multiple regions with full statistics and histogram analysis
                    await executeRegionCreation(client, userId, session, userProfile, 2);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 2000));
                    await executeRegionStatistics(client, userId, session, userProfile, 2);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 5000));
                    
                    if (Math.random() < 0.5) {
                        await executeSpectralProfile(client, userId, session, userProfile, 2);
                        actionCount++;
                        await new Promise(resolve => setTimeout(resolve, 10000));
                    }
                    
                    if (Math.random() < 0.5) {
                        await executeHistogramRequirements(client, userId, session, userProfile, 2);
                        actionCount++;
                        await new Promise(resolve => setTimeout(resolve, 5000));
                    }

                } else { // power_user
                    // Complex regions and spectral analysis
                    await executeRegionCreation(client, userId, session, userProfile, 2);
                    actionCount++;
                    await executeRegionStatistics(client, userId, session, userProfile, 2);
                    actionCount++;
                    await executeSpectralProfile(client, userId, session, userProfile, 2);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 15000));
                }

            } catch (error) {
                console.log(`   ⚠️ User ${userId}: Phase 2 error - ${error}`);
            }
        }

        session.phaseMetrics.phase2Duration = performance.now() - phaseStart;
        session.phaseMetrics.phase2Actions = session.actions.filter(a => a.phase === 2).length;
        console.log(`   ✓ User ${userId}: Phase 2 complete (${session.phaseMetrics.phase2Actions} actions)`);
    }

    /**
     * PHASE 3: Advanced Operations (7-13 minutes)
     */
    async function executePhase3Advanced(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile
    ): Promise<void> {
        const phaseStart = performance.now();
        const phaseDuration = calculatePhaseDuration('ADVANCED');
        const phaseEnd = Date.now() + phaseDuration;

        console.log(`   🚀 User ${userId}: Phase 3 - Advanced Operations (${(phaseDuration / 60000).toFixed(1)} min)`);
        const phaseStartTime = Date.now();
        let lastProgressLog = Date.now();
        let actionCount = 0;

        while (Date.now() < phaseEnd) {
            // Progress heartbeat every 2 minutes
            if (Date.now() - lastProgressLog > 120000) {
                const elapsed = ((Date.now() - phaseStartTime) / 60000).toFixed(1);
                const remaining = ((phaseEnd - Date.now()) / 60000).toFixed(1);
                console.log(`   📊 User ${userId}: Phase 3 progress - ${elapsed} min elapsed, ${remaining} min remaining, ${actionCount} actions`);
                lastProgressLog = Date.now();
            }
            try {
                if (userProfile === 'explorer') {
                    // Basic contours with more cursor interactions
                    if (Math.random() < 0.3) {
                        await executeContourGeneration(client, userId, session, userProfile, 3);
                        actionCount++;
                        await new Promise(resolve => setTimeout(resolve, 8000));
                    }
                    
                    // Frequent cursor movements for exploration
                    await executeCursorMovement(client, userId, session, userProfile, 3);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 3000));
                    
                    if (Math.random() < 0.4) {
                        await executeGetFileList(client, userId, session, userProfile, 3);
                        actionCount++;
                        await new Promise(resolve => setTimeout(resolve, 3000));
                    }
                    
                    await executeCursorMovement(client, userId, session, userProfile, 3);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 3000));

                } else if (userProfile === 'analyst') {
                    // Contours + vector overlay visualization with interleaved interactions
                    await executeContourGeneration(client, userId, session, userProfile, 3);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 5000));
                    
                    // Cursor movements between heavy ops
                    await executeCursorMovement(client, userId, session, userProfile, 3);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 5000));
                    
                    // More cursor interactions
                    await executeCursorMovement(client, userId, session, userProfile, 3);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 5000));

                } else { // power_user
                    // Advanced contours with interleaved light operations
                    await executeContourGeneration(client, userId, session, userProfile, 3);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 5000));
                    
                    // Interleave cursor movements during heavy operations
                    await executeCursorMovement(client, userId, session, userProfile, 3);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 5000));
                    
                    // More cursor movements for user engagement
                    await executeCursorMovement(client, userId, session, userProfile, 3);
                    actionCount++;
                    await new Promise(resolve => setTimeout(resolve, 5000));
                }

            } catch (error) {
                console.log(`   ⚠️ User ${userId}: Phase 3 error - ${error}`);
            }
        }

        session.phaseMetrics.phase3Duration = performance.now() - phaseStart;
        session.phaseMetrics.phase3Actions = session.actions.filter(a => a.phase === 3).length;
        console.log(`   ✓ User ${userId}: Phase 3 complete (${session.phaseMetrics.phase3Actions} actions)`);
    }

    // ========================================================================
    // OPERATION EXECUTION FUNCTIONS
    // ========================================================================

    async function executeCursorMovement(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile,
        phase: WorkflowPhase
    ): Promise<void> {
        const start = performance.now();
        try {
            const x = Math.random() * 512;
            const y = Math.random() * 512;
            
            client.setCursor(0, x, y);
            
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'SET_CURSOR',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success: true,
                phase,
                userProfile,
                operationComplexity: 'light',
                cpuIntensive: false
            });
        } catch (error) {
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'SET_CURSOR',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success: false,
                error: error instanceof Error ? error.message : 'Unknown error',
                phase,
                userProfile,
                operationComplexity: 'light',
                cpuIntensive: false
            });
        }
    }

    async function executeGetFileList(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile,
        phase: WorkflowPhase
    ): Promise<void> {
        const start = performance.now();
        try {
            const fileListResponse = await client.getFileList('/', CARTA.FileListFilterMode.FITS);
            
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'GET_FILE_LIST',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success: fileListResponse?.success ?? false,
                phase,
                userProfile,
                operationComplexity: 'light',
                cpuIntensive: false
            });
        } catch (error) {
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'GET_FILE_LIST',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success: false,
                error: error instanceof Error ? error.message : 'Unknown error',
                phase,
                userProfile,
                operationComplexity: 'light',
                cpuIntensive: false
            });
        }
    }

    async function executeSpatialProfile(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile,
        phase: WorkflowPhase
    ): Promise<void> {
        const start = performance.now();
        try {
            client.setSpatialRequirements({
                fileId: 0,
                regionId: 0,
                spatialProfiles: [{
                    coordinate: "x",
                    start: 0,
                    end: 512,
                    mip: 1,
                    width: 1
                }]
            });
            
            // Wait for spatial profile data from backend (1 message typically)
            let success = false;
            let error: string | undefined = undefined;
            
            try {
                await withTimeout(
                    Stream(CARTA.SpatialProfileData, 1, client),
                    60 * 1000, // 1 minute timeout
                    'Spatial Profile Data',
                    userId
                );
                success = true;
            } catch (streamErr) {
                error = streamErr instanceof Error ? streamErr.message : 'Unknown error';
                console.log(`   ⚠️ User ${userId}: Spatial profile error - ${error}`);
            }
            
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'SPATIAL_PROFILE',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success,
                error,
                phase,
                userProfile,
                operationComplexity: 'light',
                cpuIntensive: false
            });
        } catch (error) {
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'SPATIAL_PROFILE',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success: false,
                error: error instanceof Error ? error.message : 'Unknown error',
                phase,
                userProfile,
                operationComplexity: 'light',
                cpuIntensive: false
            });
        }
    }

    async function executeRegionCreation(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile,
        phase: WorkflowPhase
    ): Promise<void> {
        const start = performance.now();
        let success = false;
        let error: string | undefined = undefined;
        
        try {
            const centerX = 256 + (Math.random() - 0.5) * 200;
            const centerY = 256 + (Math.random() - 0.5) * 200;
            
            const ack = await withTimeout(
                client.setRegion(0, -1, {
                    regionType: CARTA.RegionType.RECTANGLE,
                    controlPoints: [
                        { x: centerX, y: centerY },
                        { x: 20 + Math.random() * 30, y: 20 + Math.random() * 30 }
                    ],
                    rotation: 0
                }),
                TEST_CONFIG.SET_REGION_ACK_TIMEOUT_MS,
                'SetRegion ACK',
                userId
            );
            
            // Validate ACK - backend might reject operation even if message was sent
            if (ack.success === true) {
                success = true;
            } else {
                success = false;
                error = ack.message || 'Region creation rejected by backend';
            }
            
        } catch (err) {
            success = false;
            error = err instanceof Error ? err.message : 'Connection error';
        }
        
        const end = performance.now();
        recordAction(session, {
            userId,
            actionType: 'SET_REGION',
            startTime: start - experimentStartTime,
            endTime: end - experimentStartTime,
            duration: end - start,
            success,
            error,
            phase,
            userProfile,
            operationComplexity: 'medium',
            cpuIntensive: false
        });
    }

    async function executeRegionStatistics(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile,
        phase: WorkflowPhase
    ): Promise<void> {
        const start = performance.now();
        try {
            client.setStatsRequirements({
                fileId: 0,
                regionId: 1,
                statsConfigs: [{
                    coordinate: "z",
                    statsTypes: [
                        CARTA.StatsType.NumPixels,
                        CARTA.StatsType.Sum,
                        CARTA.StatsType.Mean,
                        CARTA.StatsType.RMS,
                        CARTA.StatsType.Sigma,
                        CARTA.StatsType.Min,
                        CARTA.StatsType.Max
                    ]
                }]
            });
            
            // Wait for stats data (backend sends 1-2 messages per stats request)
            let success = false;
            let error: string | undefined = undefined;
            
            try {
                await withTimeout(
                    Stream(CARTA.RegionStatsData, 1, client),
                    90 * 1000, // 90 second timeout (region stats can be slow under heavy load)
                    'Region Stats Data',
                    userId
                );
                success = true;
            } catch (streamErr) {
                error = streamErr instanceof Error ? streamErr.message : 'Unknown error';
                console.log(`   ⚠️ User ${userId}: Region stats error - ${error}`);
            }
            
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'REGION_STATS',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success,
                error,
                phase,
                userProfile,
                operationComplexity: 'medium',
                cpuIntensive: true
            });
        } catch (error) {
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'REGION_STATS',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success: false,
                error: error instanceof Error ? error.message : 'Unknown error',
                phase,
                userProfile,
                operationComplexity: 'medium',
                cpuIntensive: true
            });
        }
    }

    async function executeSpectralProfile(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile,
        phase: WorkflowPhase
    ): Promise<void> {
        const start = performance.now();
        try {
            // Vary stats types to ensure backend processes each request
            // (Backend caches identical requests, so we vary parameters for realistic testing)
            const statsTypeOptions = [
                [CARTA.StatsType.Mean, CARTA.StatsType.Sigma],
                [CARTA.StatsType.Mean, CARTA.StatsType.RMS],
                [CARTA.StatsType.Mean, CARTA.StatsType.Sigma, CARTA.StatsType.RMS],
                [CARTA.StatsType.Sum, CARTA.StatsType.Mean],
                [CARTA.StatsType.Mean, CARTA.StatsType.Min, CARTA.StatsType.Max]
            ];
            const selectedStats = statsTypeOptions[Math.floor(Math.random() * statsTypeOptions.length)];
            
            client.setSpectralRequirements({
                fileId: 0,
                regionId: 1,
                spectralProfiles: [{
                    coordinate: "z",
                    statsTypes: selectedStats
                }]
            });
            
            // Wait for spectral profile data from backend (uses progress flag, InputNum ignored)
            // Stream() resolves when data.progress === 1, not based on message count
            let success = false;
            let error: string | undefined = undefined;
            
            try {
                await withTimeout(
                    Stream(CARTA.SpectralProfileData, 1, client), // InputNum doesn't matter - uses progress flag
                    120 * 1000, // 2 minute timeout (spectral profile can be slow under heavy load)
                    'Spectral Profile Data',
                    userId
                );
                success = true;
            } catch (streamErr) {
                error = streamErr instanceof Error ? streamErr.message : 'Unknown error';
                console.log(`   ⚠️ User ${userId}: Spectral profile error - ${error}`);
            }
            
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'SPECTRAL_PROFILE',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success,
                error,
                phase,
                userProfile,
                operationComplexity: 'medium',
                cpuIntensive: true
            });
        } catch (error) {
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'SPECTRAL_PROFILE',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success: false,
                error: error instanceof Error ? error.message : 'Unknown error',
                phase,
                userProfile,
                operationComplexity: 'medium',
                cpuIntensive: true
            });
        }
    }

    async function executeHistogramRequirements(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile,
        phase: WorkflowPhase
    ): Promise<void> {
        const start = performance.now();
        try {
            // Request histogram for random channel to analyze data distribution
            client.setHistogramRequirements({
                fileId: 0,
                regionId: 1,
                histograms: [{
                    channel: Math.floor(Math.random() * 400), // Random channel in cube
                    numBins: 256
                }]
            });
            
            // Wait for histogram data from backend
            let success = false;
            let error: string | undefined = undefined;
            
            try {
                await withTimeout(
                    Stream(CARTA.RegionHistogramData, 1, client),
                    30 * 1000, // 30 second timeout
                    'Histogram Data',
                    userId
                );
                success = true;
            } catch (streamErr) {
                error = streamErr instanceof Error ? streamErr.message : 'Unknown error';
                console.log(`   ⚠️ User ${userId}: Histogram error - ${error}`);
            }
            
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'HISTOGRAM',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success,
                error,
                phase,
                userProfile,
                operationComplexity: 'medium',
                cpuIntensive: false
            });
        } catch (error) {
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'HISTOGRAM',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success: false,
                error: error instanceof Error ? error.message : 'Unknown error',
                phase,
                userProfile,
                operationComplexity: 'medium',
                cpuIntensive: false
            });
        }
    }

    async function executeContourGeneration(
        client: MessageController,
        userId: number,
        session: EnhancedUserSessionMetrics,
        userProfile: UserProfile,
        phase: WorkflowPhase
    ): Promise<void> {
        const start = performance.now();
        try {
            // Vary contour levels slightly to ensure backend processes each request
            // (Backend caches identical requests, so we vary parameters for realistic testing)
            const baseLevel = 0.2 + (Math.random() * 0.1); // 0.2-0.3
            const level2 = 0.4 + (Math.random() * 0.1);   // 0.4-0.5
            const level3 = 0.6 + (Math.random() * 0.1);   // 0.6-0.7
            const level4 = 0.8 + (Math.random() * 0.1);   // 0.8-0.9
            
            client.setContourParameters({
                fileId: 0,
                referenceFileId: 0,
                imageBounds: { xMin: 0, xMax: 512, yMin: 0, yMax: 512 },
                levels: [baseLevel, level2, level3, level4],
                smoothingMode: CARTA.SmoothingMode.GaussianBlur,
                smoothingFactor: 4 + Math.floor(Math.random() * 2), // 4-5
                decimationFactor: 4,
                compressionLevel: 8,
                contourChunkSize: 100000
            });
            
            // Wait for contour data (backend sends 4 messages in ~100ms bursts)
            let success = false;
            let error: string | undefined = undefined;
            
            try {
                await withTimeout(
                    Stream(CARTA.ContourImageData, 4, client),
                    90 * 1000, // 90 second timeout (contours can be slow under heavy load)
                    'Contour Data',
                    userId
                );
                success = true;
            } catch (streamErr) {
                error = streamErr instanceof Error ? streamErr.message : 'Unknown error';
                console.log(`   ⚠️ User ${userId}: Contour error - ${error}`);
            }
            
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'CONTOUR_GENERATION',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success,
                error,
                phase,
                userProfile,
                operationComplexity: 'heavy',
                cpuIntensive: true,
                dataTransferSize: success ? 200000 : undefined
            });
        } catch (error) {
            const end = performance.now();
            recordAction(session, {
                userId,
                actionType: 'CONTOUR_GENERATION',
                startTime: start - experimentStartTime,
                endTime: end - experimentStartTime,
                duration: end - start,
                success: false,
                error: error instanceof Error ? error.message : 'Unknown error',
                phase,
                userProfile,
                operationComplexity: 'heavy',
                cpuIntensive: true
            });
        }
    }

    // ========================================================================
    // METRICS AND REPORTING
    // ========================================================================

    function recordAction(session: EnhancedUserSessionMetrics, action: EnhancedActionMetrics): void {
        session.actions.push(action);
        session.totalActions++;
        
        if (action.success) {
            session.successfulActions++;
        } else {
            session.failedActions++;
        }

        // Update operation counts
        if (action.operationComplexity === 'light') {
            session.operationCounts.lightweight++;
        } else if (action.operationComplexity === 'medium') {
            session.operationCounts.medium++;
        } else {
            session.operationCounts.heavyweight++;
        }
    }

    function calculateSessionMetrics(session: EnhancedUserSessionMetrics): void {
        if (session.actions.length === 0) return;

        const durations = session.actions.map(a => a.duration).sort((a, b) => a - b);
        const getPercentile = (arr: number[], percentile: number): number => {
            if (arr.length === 0) return 0;
            const index = Math.ceil(arr.length * percentile) - 1;
            return arr[Math.max(0, index)];
        };
        
        session.averageActionLatency = durations.reduce((sum, d) => sum + d, 0) / durations.length;
        session.p95ActionLatency = getPercentile(durations, 0.95);
        session.p99ActionLatency = getPercentile(durations, 0.99);
    }

    function calculateEnhancedMetrics(results: EnhancedExperimentResults): void {
        const allActions = results.userSessions.flatMap(s => s.actions);
        const successfulActions = allActions.filter(a => a.success);
        const durations = allActions.map(a => a.duration).sort((a, b) => a - b);

        // Helper function for correct percentile calculation
        const getPercentile = (arr: number[], percentile: number): number => {
            if (arr.length === 0) return 0;
            const index = Math.ceil(arr.length * percentile) - 1;
            return arr[Math.max(0, index)];
        };

        // Overall performance
        results.performance.totalActions = allActions.length;
        results.performance.successfulActions = successfulActions.length;
        results.performance.failedActions = allActions.length - successfulActions.length;
        results.performance.successRate = allActions.length > 0 ? 
            (successfulActions.length / allActions.length) * 100 : 0;

        if (durations.length > 0) {
            results.performance.averageLatency = durations.reduce((sum, d) => sum + d, 0) / durations.length;
            results.performance.minLatency = durations[0];
            results.performance.maxLatency = durations[durations.length - 1];
            results.performance.p50Latency = getPercentile(durations, 0.50);
            results.performance.p95Latency = getPercentile(durations, 0.95);
            results.performance.p99Latency = getPercentile(durations, 0.99);
        }

        // Operation breakdown
        const actionTypes: EnhancedActionType[] = [
            'CONNECTION', 'FILE_OPEN', 'SET_CURSOR', 'GET_FILE_LIST', 
            'SPATIAL_PROFILE', 'SET_REGION', 'REGION_STATS', 'SPECTRAL_PROFILE',
            'HISTOGRAM', 'CONTOUR_GENERATION'
        ];
        
        for (const actionType of actionTypes) {
            const actions = allActions.filter(a => a.actionType === actionType);
            if (actions.length > 0) {
                const successful = actions.filter(a => a.success);
                const actionDurations = actions.map(a => a.duration).sort((a, b) => a - b);
                results.operationBreakdown[actionType] = {
                    count: actions.length,
                    successRate: (successful.length / actions.length) * 100,
                    avgLatency: actionDurations.reduce((sum, d) => sum + d, 0) / actionDurations.length,
                    p95Latency: getPercentile(actionDurations, 0.95)
                };
            }
        }

        // Phase analysis
        const phase1Actions = allActions.filter(a => a.phase === 1);
        const phase2Actions = allActions.filter(a => a.phase === 2);
        const phase3Actions = allActions.filter(a => a.phase === 3);

        results.phaseAnalysis.phase1.totalActions = phase1Actions.length;
        results.phaseAnalysis.phase2.totalActions = phase2Actions.length;
        results.phaseAnalysis.phase3.totalActions = phase3Actions.length;

        if (results.userSessions.length > 0) {
            results.phaseAnalysis.phase1.avgDuration = 
                results.userSessions.reduce((sum, s) => sum + s.phaseMetrics.phase1Duration, 0) / results.userSessions.length;
            results.phaseAnalysis.phase2.avgDuration = 
                results.userSessions.reduce((sum, s) => sum + s.phaseMetrics.phase2Duration, 0) / results.userSessions.length;
            results.phaseAnalysis.phase3.avgDuration = 
                results.userSessions.reduce((sum, s) => sum + s.phaseMetrics.phase3Duration, 0) / results.userSessions.length;
        }
    }

    function logEnhancedResults(results: EnhancedExperimentResults): void {
        console.log(`\n📊 EXPERIMENT 2 RESULTS SUMMARY:`);
        console.log(`   ================================`);
        console.log(`   Experiment: ${results.experimentName}`);
        console.log(`   Duration: ${(results.duration / 1000 / 60).toFixed(2)} minutes`);
        console.log(`   Ingress Controller: ${results.ingressController.toUpperCase()}`);
        console.log(`   Concurrent Users: ${results.concurrentUsers}`);
        console.log(`   Dataset: ${results.dataset}`);
        console.log(``);
        console.log(`   👥 USER PROFILE DISTRIBUTION:`);
        console.log(`     Explorers: ${results.profileDistribution.explorers} (${((results.profileDistribution.explorers / results.concurrentUsers) * 100).toFixed(1)}%)`);
        console.log(`     Analysts: ${results.profileDistribution.analysts} (${((results.profileDistribution.analysts / results.concurrentUsers) * 100).toFixed(1)}%)`);
        console.log(`     Power Users: ${results.profileDistribution.powerUsers} (${((results.profileDistribution.powerUsers / results.concurrentUsers) * 100).toFixed(1)}%)`);
        console.log(``);
        console.log(`   📈 OVERALL PERFORMANCE:`);
        console.log(`     Total Actions: ${results.performance.totalActions}`);
        console.log(`     Successful Actions: ${results.performance.successfulActions}`);
        console.log(`     Failed Actions: ${results.performance.failedActions}`);
        console.log(`     Success Rate: ${results.performance.successRate.toFixed(2)}%`);
        console.log(`     Average Latency: ${results.performance.averageLatency.toFixed(2)}ms`);
        console.log(`     P50 Latency: ${results.performance.p50Latency.toFixed(2)}ms`);
        console.log(`     P95 Latency: ${results.performance.p95Latency.toFixed(2)}ms`);
        console.log(`     P99 Latency: ${results.performance.p99Latency.toFixed(2)}ms`);
        console.log(``);
        console.log(`   🔍 PHASE ANALYSIS:`);
        console.log(`     Phase 1 (Exploration): ${(results.phaseAnalysis.phase1.avgDuration / 60000).toFixed(1)} min avg, ${results.phaseAnalysis.phase1.totalActions} actions`);
        console.log(`     Phase 2 (Analysis): ${(results.phaseAnalysis.phase2.avgDuration / 60000).toFixed(1)} min avg, ${results.phaseAnalysis.phase2.totalActions} actions`);
        console.log(`     Phase 3 (Advanced): ${(results.phaseAnalysis.phase3.avgDuration / 60000).toFixed(1)} min avg, ${results.phaseAnalysis.phase3.totalActions} actions`);
        console.log(``);
        
        if (results.failover?.enabled) {
            console.log(`   🔄 FAILOVER TEST RESULTS:`);
            if (results.failover.ingressPodDeleted) {
                console.log(`     ✅ Ingress pod deleted successfully`);
                if (results.failover.triggerTime) {
                    console.log(`     ⏱️  Triggered at: ${(results.failover.triggerTime / 60000).toFixed(2)} min into test`);
                }
                if (results.failover.ingressDowntime !== undefined) {
                    console.log(`     ⏳ Ingress downtime: ${(results.failover.ingressDowntime / 1000).toFixed(2)} seconds`);
                }
                if (results.failover.recoveryTime) {
                    console.log(`     🔄 System recovery time: ${(results.failover.recoveryTime / 1000).toFixed(2)} seconds`);
                }
                if (results.failover.reconnectionAttempts !== undefined) {
                    console.log(`     🔌 Reconnection attempts: ${results.failover.reconnectionAttempts}`);
                    console.log(`     ✅ Successful reconnections: ${results.failover.reconnectionSuccesses || 0}`);
                }
                if (results.failover.connectionBehavior) {
                    const cb = results.failover.connectionBehavior;
                    console.log(`     📊 Connection Behavior:`);
                    console.log(`        Active before failover: ${cb.connectionsActiveBeforeFailover}`);
                    console.log(`        Dropped during downtime: ${cb.connectionsDroppedDuringDowntime}`);
                    console.log(`        Connections with errors: ${cb.connectionsWithErrors}`);
                    console.log(`        State changes tracked: ${cb.connectionStateChanges.length}`);
                }
            } else {
                console.log(`     ❌ Failover trigger failed or not executed`);
            }
            console.log(``);
        }
        console.log(`   🎯 OPERATION BREAKDOWN (Top Operations):`);
        
        const sortedOps = Object.entries(results.operationBreakdown)
            .sort(([,a], [,b]) => b.count - a.count)
            .slice(0, 10);
        
        sortedOps.forEach(([type, metrics]) => {
            console.log(`     ${type}: ${metrics.count} ops, ${metrics.successRate.toFixed(1)}% success, ${metrics.avgLatency.toFixed(0)}ms avg`);
        });
    }

    function exportEnhancedResults(results: EnhancedExperimentResults): void {
        console.log(`\n💾 Exporting results to JSON...`);
        
        if (!fs.existsSync(RESULTS_DIR)) {
            fs.mkdirSync(RESULTS_DIR, { recursive: true });
        }
        
        const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
        const aff = results.runMetadata.sessionAffinityDeclared ? 'affinity' : 'no-affinity';
        const fo = results.runMetadata.failoverEnabled ? 'failover' : 'steady';
        const rep = results.runMetadata.replicateId
            ? `rep${results.runMetadata.replicateId}-`
            : '';
        const filename = `experiment-2-${results.ingressController}-${fo}-${aff}-${rep}${timestamp}.json`;
        const filePath = path.join(RESULTS_DIR, filename);
        
        // Optimized export: Only essential metrics (like baseline approach)
        // Avoids heavy processing that can timeout with 50+ users
        const optimizedResults = {
            experimentName: results.experimentName,
            timestamp: results.timestamp,
            duration: results.duration,
            concurrentUsers: results.concurrentUsers,
            ingressController: results.ingressController,
            dataset: results.dataset,
            runMetadata: results.runMetadata,
            performance: results.performance,
            profileDistribution: results.profileDistribution,
            operationBreakdown: results.operationBreakdown,
            phaseAnalysis: results.phaseAnalysis,
            // Include failover data if available
            ...(results.failover ? { failover: results.failover } : {}),
            // Summary-level user data (not per-action details to reduce file size)
            userSessionSummary: results.userSessions.map(s => ({
                userId: s.userId,
                userProfile: s.userProfile,
                connectionTime: s.connectionTime,
                fileOpenTime: s.fileOpenTime,
                totalActions: s.totalActions,
                successfulActions: s.successfulActions,
                failedActions: s.failedActions,
                averageActionLatency: s.averageActionLatency,
                p95ActionLatency: s.p95ActionLatency,
                p99ActionLatency: s.p99ActionLatency
            }))
        };
        
        fs.writeFileSync(filePath, JSON.stringify(optimizedResults, null, 2));
        console.log(`   ✅ Results exported: ${filename}`);
        console.log(`   📊 Summary metrics saved (${(fs.statSync(filePath).size / 1024 / 1024).toFixed(2)}MB)`);
    }
});

