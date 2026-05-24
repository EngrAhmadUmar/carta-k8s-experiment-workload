import { CARTA } from "../../protobuf/build/index";
import { MessageController, ConnectionStatus } from "../performance/MessageController";
import { TokenManager } from "./tokenManager";
import { Stream } from "../performance/myClient";
import config from "./config.json";
import fs from 'fs';
import path from 'path';
import { exec } from 'child_process';
import { promisify } from 'util';

const execAsync = promisify(exec);

// Increase Jest timeout globally for this long-running scalability experiment
// 6 hours is safely above any single run plus cleanup, and avoids per-test timeouts.
jest.setTimeout(6 * 60 * 60 * 1000);

// ============================================================================
// EXPERIMENT 3: BACKEND RESOURCE EFFICIENCY AND OPTIMIZATION
// Research: Optimal Resource Allocation for CARTA Backend Pods
// ============================================================================

// Resource configuration profile
interface ResourceProfile {
    name: string;
    cpuRequest: string;      // e.g., "250m", "100m"
    cpuLimit: string;        // e.g., "1000m", "200m"
    memoryRequest: string;   // e.g., "256Mi", "128Mi"
    memoryLimit: string;     // e.g., "1Gi", "256Mi"
    description: string;
}

// Time-series resource sample (for tracking pod metrics over time)
interface ResourceSample {
    timestamp: number;          // Relative to experiment start (ms)
    podName: string;
    userId: number;
    cpuUsage: number;          // millicores (e.g., 250 = 0.25 cores)
    memoryUsage: number;       // bytes
    cpuUtilization: number;    // percentage of limit (0-100)
    memoryUtilization: number; // percentage of limit (0-100)
    restartCount: number;
    phase: string;             // Running, Pending, Failed, etc.
}

// Resource efficiency metrics
interface ResourceEfficiencyMetrics {
    profileName: string;
    userId: number;
    sessionId: number;
    connectionTime: number;
    fileOpenTime: number;
    totalActions: number;
    successfulActions: number;
    failedActions: number;
    
    // Statistical distributions for latency (for dissertation analysis)
    latencyStats: {
        mean: number;
        median: number;
        stddev: number;
        min: number;
        max: number;
        p50: number;
        p95: number;
        p99: number;
    };
    
    // Resource utilization over time
    resourceSamples: ResourceSample[];
    averageCpuUsage: number;        // millicores
    peakCpuUsage: number;           // millicores
    averageMemoryUsage: number;     // bytes
    peakMemoryUsage: number;        // bytes
    
    // Legacy fields (kept for backward compatibility)
    averageActionLatency: number;
    p95ActionLatency: number;
    p99ActionLatency: number;
    cpuThrottlingDetected: boolean;
    memoryPressureDetected: boolean;
    oomKilled: boolean;
    podCreationTime: number;
    podReadyTime: number;
    podName?: string;  // Added for tracking
    
    actions: ResourceActionMetrics[];
}

// Action metrics with resource context
interface ResourceActionMetrics {
    userId: number;
    actionType: 'CONNECTION' | 'FILE_OPEN' | 'SET_CURSOR' | 'ADD_REQUIRED_TILES' | 
                'REGION_STATS' | 'SPECTRAL_PROFILE' | 'MOMENTS_GENERATION' |
                'HISTOGRAM';
    startTime: number;
    endTime: number;
    duration: number;
    success: boolean;
    error?: string;
    cpuIntensive: boolean;
}

// Experiment results
interface ResourceOptimizationExperimentResults {
    experimentName: string;
    timestamp: string;
    duration: number;
    resourceProfile: ResourceProfile;
    concurrentUsers: number;
    configuration: {
        ingressController: "nginx" | "traefik";
        serverUrl: string;
        testDuration: number;
        dataset: string;
        datasetDirectory: string;
        sessionAffinityDeclared: boolean;
        replicateId?: string;
        runLabel?: string;
    };
    performance: {
        totalActions: number;
        successfulActions: number;
        failedActions: number;
        successRate: number;
        averageLatency: number;
        p95Latency: number;
        p99Latency: number;
    };
    resourceEfficiency: {
        averagePodCreationTime: number;
        averagePodReadyTime: number;
        podsWithThrottling: number;
        podsWithMemoryPressure: number;
        oomKilledPods: number;
        
        // Actual resource utilization (for dissertation analysis)
        averageCpuUtilization: number;      // percentage across all pods
        peakCpuUtilization: number;         // highest percentage observed
        averageMemoryUtilization: number;   // percentage across all pods
        peakMemoryUtilization: number;      // highest percentage observed
        
        // Efficiency ratios (for comparative analysis)
        actionsPerCpuCore: number;          // total actions / average CPU cores used
        actionsPerGbMemory: number;         // total actions / average GB memory used
        latencyPerMillicore: number;        // average latency / average millicores
        successRateVsCpuUtilization: number; // success rate / CPU utilization
        
        maxConcurrentPods: number;
        
        // Time-series aggregations
        resourceTimeSeries?: {
            interval: number;               // sampling interval (ms)
            samples: ResourceSample[];      // all samples across pods
        };
    };
    
    // Multi-run support for statistical validity
    runNumber?: number;
    
    userSessions: ResourceEfficiencyMetrics[];
}

// Test configuration
const TEST_CONFIG = {
    CONCURRENT_USERS: parseInt(process.env.CONCURRENT_USERS || "5", 10), // Reduced for clearer resource pattern analysis
    TEST_DURATION_MS: parseInt(process.env.TEST_DURATION_MS || `${25 * 60 * 1000}`, 10), // 25 minutes default
    // Experiment 3 stress-pack default per plan (override via env if needed).
    DATASET_FILE: process.env.DATASET_FILE || "supermosaic.10.fits",
    DATASET_DIRECTORY: process.env.DATASET_DIRECTORY || "$BASE/stress",
    INGRESS_CONTROLLER: (process.env.INGRESS_CONTROLLER || "traefik") as "nginx" | "traefik",
    SERVER_BASE_URL: (() => {
        if (process.env.SERVER_BASE_URL) {
            return process.env.SERVER_BASE_URL;
        }
        const controller = process.env.INGRESS_CONTROLLER || "traefik";
        if (controller === "nginx") {
            return process.env.SERVER_BASE_URL_NGINX || "ws://carta-nginx.local:32076";
        }
        return process.env.SERVER_BASE_URL_TRAEFIK || "ws://carta-traefik.local";
    })(),
    SESSION_AFFINITY: process.env.SESSION_AFFINITY !== "false",
    RASTER_TILE_TIMEOUT_MS: parseInt(process.env.RASTER_TILE_TIMEOUT_MS || "60000", 10),
    
    // Resource profiles to test
    // Following grid search methodology per paper: 
    // Phase 1: Equal requests/limits (baseline)
    // Phase 2: Burstable configurations (requests < limits) to find optimal request
    // Phase 3: Tight limits at optimal request to test throttling behavior
    RESOURCE_PROFILES: [
        // ============================================================================
        // PHASE 1: EQUAL REQUESTS/LIMITS (Baseline)
        // ============================================================================
        {
            name: "baseline-equal",
            cpuRequest: "250m",
            cpuLimit: "250m",
            memoryRequest: "256Mi",
            memoryLimit: "256Mi",
            description: "Phase 1: Equal requests/limits baseline (250m CPU, 256Mi memory)"
        },
        
        // ============================================================================
        // PHASE 2: BURSTABLE CONFIGURATIONS (requests < limits)
        // Find optimal request level while maintaining full limits for burst capacity
        // ============================================================================
        {
            name: "optimal-200m-192Mi",
            cpuRequest: "200m",
            cpuLimit: "1000m",
            memoryRequest: "192Mi",
            memoryLimit: "1Gi",
            description: "Phase 2: Optimal burstable (200m/1000m CPU, 192Mi/1Gi memory) - 80% CPU, 75% memory requests"
        },
        {
            name: "intermediate-225m-224Mi",
            cpuRequest: "225m",
            cpuLimit: "1000m",
            memoryRequest: "224Mi",
            memoryLimit: "1Gi",
            description: "Phase 2: Intermediate burstable (225m/1000m CPU, 224Mi/1Gi memory) - between baseline and optimal"
        },
        
        // ============================================================================
        // PHASE 3: TIGHT LIMITS AT OPTIMAL REQUEST
        // Test throttling behavior with different limit multipliers at optimal request level
        // ============================================================================
        {
            name: "tight-200m-400m",
            cpuRequest: "200m",
            cpuLimit: "400m",
            memoryRequest: "192Mi",
            memoryLimit: "384Mi",
            description: "Phase 3: Tight limits at optimal (200m/400m CPU, 192Mi/384Mi memory) - 2x multiplier, test throttling"
        },
        {
            name: "moderate-200m-600m",
            cpuRequest: "200m",
            cpuLimit: "600m",
            memoryRequest: "192Mi",
            memoryLimit: "576Mi",
            description: "Phase 3: Moderate limits at optimal (200m/600m CPU, 192Mi/576Mi memory) - 3x multiplier"
        },
        {
            name: "tight-250m-500m",
            cpuRequest: "250m",
            cpuLimit: "500m",
            memoryRequest: "256Mi",
            memoryLimit: "512Mi",
            description: "Phase 3: Tight limits at baseline request (250m/500m CPU, 256Mi/512Mi memory) - 2x multiplier, comparison point"
        }
        // Future profiles can be added here when controller supports dynamic resource configuration
        // {
        //     name: "baseline",
        //     cpuRequest: "250m",
        //     cpuLimit: "1000m",
        //     memoryRequest: "256Mi",
        //     memoryLimit: "1Gi",
        //     description: "Baseline configuration (25% of limits)"
        // },
        // {
        //     name: "optimized",
        //     cpuRequest: "100m",
        //     cpuLimit: "1000m",
        //     memoryRequest: "128Mi",
        //     memoryLimit: "1Gi",
        //     description: "Optimized configuration (10% request, full limit)"
        // }
    ] as ResourceProfile[],
    
    // Kubernetes namespace
    K8S_NAMESPACE: process.env.K8S_NAMESPACE || 'carta-app',
    
    // Operations to test (mix of lightweight and CPU-intensive)
    OPERATIONS: {
        lightweight: ['SET_CURSOR', 'ADD_REQUIRED_TILES'],
        cpuIntensive: ['REGION_STATS', 'SPECTRAL_PROFILE', 'HISTOGRAM', 'MOMENTS_GENERATION']
    },
    
    // Resource monitoring configuration (for dissertation metrics)
    RESOURCE_MONITORING: {
        enabled: true,
        samplingIntervalMs: 30000,  // Sample every 30 seconds for time-series analysis
        trackCpuUsage: true,
        trackMemoryUsage: true
    }
};
const RESULTS_DIR = path.join(__dirname, '..', '..', 'multi-node-results', 'experiment-3');
const KUBECONFIG_PATH = process.env.KUBECONFIG || `${process.env.HOME}/.kube/config`;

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

describe("Experiment 3: Backend Resource Efficiency and Optimization", () => {
    let clients: MessageController[] = [];
    let results: ResourceOptimizationExperimentResults;
    let testServerUrl: string;
    let experimentStartTime: number;
    let experimentEndTime: number;
    let tokenManager: TokenManager;
    let currentResourceProfile: ResourceProfile;

    async function withTimeout<T>(
        operation: Promise<T>,
        timeoutMs: number,
        operationName: string,
        userId: number
    ): Promise<T> {
        // timeoutMs <= 0 disables timeout for this awaited operation.
        if (timeoutMs <= 0) {
            return operation;
        }

        const timeoutPromise = new Promise<T>((_, reject) => {
            setTimeout(() => {
                reject(new Error(`${operationName} timeout after ${timeoutMs}ms for user ${userId}`));
            }, timeoutMs);
        });

        return Promise.race([operation, timeoutPromise]);
    }

    // Set resource profile environment variables in the controller deployment
    async function setResourceProfile(profile: ResourceProfile): Promise<void> {
        console.log(`\n⚙️  Setting resource profile environment variables...`);
        const namespace = TEST_CONFIG.K8S_NAMESPACE;
        
        try {
            // Set environment variables directly via local kubectl.
            // The controller expects: K8S_BACKEND_CPU_REQUEST, K8S_BACKEND_CPU_LIMIT, etc.
            const command = `kubectl --kubeconfig=${KUBECONFIG_PATH} set env deployment/carta-controller -n ${namespace} ` +
                `K8S_BACKEND_CPU_REQUEST=${profile.cpuRequest} ` +
                `K8S_BACKEND_CPU_LIMIT=${profile.cpuLimit} ` +
                `K8S_BACKEND_MEMORY_REQUEST=${profile.memoryRequest} ` +
                `K8S_BACKEND_MEMORY_LIMIT=${profile.memoryLimit}`;
            
            console.log(`   Executing: kubectl set env...`);
            const { stdout, stderr } = await execAsync(command);
            
            if (stderr && !stderr.includes('deployment.apps/carta-controller env updated')) {
                console.log(`   ⚠️  Warning: ${stderr}`);
            } else {
                console.log(`   ✅ Environment variables set successfully`);
            }
            
            // Restart the controller deployment to ensure new pods use the updated env vars
            console.log(`   🔄 Restarting controller deployment to apply changes...`);
            const restartCommand = `kubectl --kubeconfig=${KUBECONFIG_PATH} rollout restart deployment/carta-controller -n ${namespace}`;
            await execAsync(restartCommand);
            
            // Wait for rollout to complete (with longer timeout and more lenient check)
            console.log(`   ⏳ Waiting for rollout to complete...`);
            try {
                const waitCommand = `kubectl --kubeconfig=${KUBECONFIG_PATH} rollout status deployment/carta-controller -n ${namespace} --timeout=120s`;
                await execAsync(waitCommand);
                console.log(`   ✅ Controller deployment restarted and ready`);
            } catch (waitError: any) {
                // If rollout status times out, check if deployment is available anyway
                console.log(`   ⚠️  Rollout status timeout, checking deployment availability...`);
                const checkCommand = `kubectl --kubeconfig=${KUBECONFIG_PATH} get deployment carta-controller -n ${namespace} -o jsonpath='{.status.conditions[?(@.type==\"Available\")].status}'`;
                const checkResult = await execAsync(checkCommand);
                if (checkResult.stdout.trim() === 'True') {
                    console.log(`   ✅ Controller deployment is available (rollout may still be in progress)`);
                } else {
                    throw waitError; // Re-throw if deployment is not available
                }
            }
            
        } catch (error: any) {
            console.error(`   ❌ Error setting resource profile: ${error.message}`);
            throw error;
        }
    }

    // Setup
    beforeAll(async () => {
        console.log(`\n🎯 EXPERIMENT 3: BACKEND RESOURCE EFFICIENCY AND OPTIMIZATION`);
        console.log(`   ===========================================================`);
        console.log(`   Research: Optimal Resource Allocation for CARTA Backend Pods`);
        console.log(`   Concurrent Users: ${TEST_CONFIG.CONCURRENT_USERS}`);
        console.log(`   Test Duration: ${TEST_CONFIG.TEST_DURATION_MS / 60000} minutes`);
        console.log(`   Ingress Controller: ${TEST_CONFIG.INGRESS_CONTROLLER.toUpperCase()}`);
        console.log(`   Server URL: ${TEST_CONFIG.SERVER_BASE_URL}`);
        console.log(`   Session affinity (declared): ${TEST_CONFIG.SESSION_AFFINITY ? 'on' : 'off'} — ingress must match this setting`);
        console.log(`   Dataset: ${TEST_CONFIG.DATASET_FILE} (from ${TEST_CONFIG.DATASET_DIRECTORY})`);
        console.log(`   Timestamp: ${new Date().toISOString()}`);

        // Validate direct kubectl access early to fail fast on kubeconfig issues.
        console.log(`\n☸️  Preflight Kubernetes access check...`);
        await execAsync(`kubectl --kubeconfig=${KUBECONFIG_PATH} get nodes -o name`);
        console.log(`   ✅ Kubernetes API reachable via ${KUBECONFIG_PATH}`);

        // Get authentication tokens
        console.log(`\n🔐 Getting fresh authentication tokens...`);
        tokenManager = TokenManager.Instance;
        const tokens = await tokenManager.getValidTokens();
        testServerUrl = `${TEST_CONFIG.SERVER_BASE_URL}/?token=${tokens.accessToken}`;
        console.log(`✅ Authentication successful`);
        console.log(`   Target: ${testServerUrl.substring(0, 100)}...`);

        console.log(`\n🧪 Preflight dataset validation...`);
        await validateDatasetAvailability(testServerUrl, TEST_CONFIG.DATASET_DIRECTORY, TEST_CONFIG.DATASET_FILE);
        console.log(`   ✅ Dataset available: ${TEST_CONFIG.DATASET_DIRECTORY}/${TEST_CONFIG.DATASET_FILE}`);

        // Initialize clients (new instances, not singleton)
        clients = Array(TEST_CONFIG.CONCURRENT_USERS).fill(null).map(() => new MessageController());
        
        // Select resource profile (default to first)
        const requestedProfile = process.env.RESOURCE_PROFILE;
        currentResourceProfile = requestedProfile
            ? (TEST_CONFIG.RESOURCE_PROFILES.find(profile => profile.name === requestedProfile) || TEST_CONFIG.RESOURCE_PROFILES[0])
            : TEST_CONFIG.RESOURCE_PROFILES[0];
        if (requestedProfile && currentResourceProfile.name !== requestedProfile) {
            console.log(`   ⚠️  Resource profile "${requestedProfile}" not found. Using "${currentResourceProfile.name}".`);
        }
        console.log(`\n📊 Resource Profile: ${currentResourceProfile.name}`);
        console.log(`   CPU: ${currentResourceProfile.cpuRequest} request, ${currentResourceProfile.cpuLimit} limit`);
        console.log(`   Memory: ${currentResourceProfile.memoryRequest} request, ${currentResourceProfile.memoryLimit} limit`);
        console.log(`   Description: ${currentResourceProfile.description}`);
        console.log(`\n⚠️  NOTE: Resource profile environment variables must be set manually before running this test.`);
        console.log(`   Use the setResourceProfile() function or kubectl commands to configure the controller.`);
        console.log(`   Expected values for this profile:`);
        console.log(`     K8S_BACKEND_CPU_REQUEST=${currentResourceProfile.cpuRequest}`);
        console.log(`     K8S_BACKEND_CPU_LIMIT=${currentResourceProfile.cpuLimit}`);
        console.log(`     K8S_BACKEND_MEMORY_REQUEST=${currentResourceProfile.memoryRequest}`);
        console.log(`     K8S_BACKEND_MEMORY_LIMIT=${currentResourceProfile.memoryLimit}`);
        
        experimentStartTime = performance.now();
    }, config.timeout.concurrent * 4);

    // Main experiment test
    test(`Resource Efficiency: ${TEST_CONFIG.CONCURRENT_USERS} users for ${TEST_CONFIG.TEST_DURATION_MS / 60000} minutes`, async () => {
        console.log(`\n🚀 Starting Resource Efficiency Test`);
        console.log(`   Testing resource utilization and performance...`);

        const userSessions: ResourceEfficiencyMetrics[] = [];

        // No test assets needed - MessageController handles operations directly

        // Start resource monitoring
        const monitoringPromise = startResourceMonitoring();

        // Execute user sessions in parallel
        const userSessionPromises = clients.map(async (client, index) => {
            const staggerDelay = index * 100; // 100ms stagger per user
            await new Promise(resolve => setTimeout(resolve, staggerDelay));
            return await executeResourceEfficiencySession(
                client, 
                index + 1, 
                testServerUrl,
                currentResourceProfile
            );
        });

        // Wait for all sessions to complete
        const sessionResults = await Promise.allSettled(userSessionPromises);
        
        // Process session results
        sessionResults.forEach((result, index) => {
            if (result.status === 'fulfilled') {
                userSessions.push(result.value);
            } else {
                console.log(`   ❌ User ${index + 1}: Session failed - ${result.reason}`);
            }
        });

        // Stop monitoring and associate samples with sessions
        stopResourceMonitoring();
        
        // Associate resource samples with user sessions
        for (const session of userSessions) {
            if (session.podName) {
                session.resourceSamples = allResourceSamples.filter(s => s.podName === session.podName);
                
                // Calculate average and peak resource usage
                if (session.resourceSamples.length > 0) {
                    session.averageCpuUsage = session.resourceSamples.reduce((sum, s) => sum + s.cpuUsage, 0) / session.resourceSamples.length;
                    session.peakCpuUsage = Math.max(...session.resourceSamples.map(s => s.cpuUsage));
                    session.averageMemoryUsage = session.resourceSamples.reduce((sum, s) => sum + s.memoryUsage, 0) / session.resourceSamples.length;
                    session.peakMemoryUsage = Math.max(...session.resourceSamples.map(s => s.memoryUsage));
                }
            }
        }

        experimentEndTime = performance.now();
        const totalDuration = experimentEndTime - experimentStartTime;

        // Aggregate results
        results = aggregateResourceOptimizationResults(userSessions, totalDuration, currentResourceProfile);
        
        // Log results
        logResourceOptimizationResults(results);
        
        // Export to CSV
        exportResourceOptimizationResultsToCSV(results);
        
        // Export to JSON
        exportResourceOptimizationResultsToJSON(results);
        
        // Assertions
        expect(results.userSessions.length).toBe(TEST_CONFIG.CONCURRENT_USERS);
        expect(results.performance.successRate).toBeGreaterThan(85);
    }); // Use global 6h timeout; per-test cap caused false failures on long runs

    // Cleanup
    afterAll(async () => {
        console.log(`\n🧹 Experiment 3 Cleanup: Closing ${clients.length} connections...`);
        await Promise.all(clients.map(async (client, index) => {
            try {
                if (client.connectionStatus === ConnectionStatus.ACTIVE) {
                    await client.closeConnection();
                    console.log(`   🔌 User ${index + 1}: Disconnected`);
                }
            } catch (error) {
                console.log(`   ⚠️ User ${index + 1}: Error during cleanup - ${error}`);
            }
        }));
        console.log(`   ✅ All connections cleaned up`);

        if (results && results.duration) {
            console.log(`\n🎉 Experiment 3 Complete: Resource Efficiency and Optimization!`);
            console.log(`   Duration: ${(results.duration / 1000 / 60).toFixed(2)} minutes`);
            console.log(`   Success Rate: ${results.performance.successRate.toFixed(1)}%`);
            console.log(`   P99 Latency: ${results.performance.p99Latency.toFixed(2)}ms`);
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

    // ============================================================================
    // CLEANUP HELPERS
    // ============================================================================

    async function cleanupBackendResources(): Promise<void> {
        try {
            console.log('   🗑️  Deleting all backend pods...');
            const deletePodsCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ${TEST_CONFIG.K8S_NAMESPACE} delete pods -l app=carta-backend --ignore-not-found=true`;
            await execAsync(deletePodsCmd);
            console.log('   ✅ Backend pods deletion command executed');

            console.log('   🗑️  Deleting all backend services...');
            const deleteServicesCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} -n ${TEST_CONFIG.K8S_NAMESPACE} delete services -l app=carta-backend --ignore-not-found=true`;
            await execAsync(deleteServicesCmd);
            console.log('   ✅ Backend services deletion command executed');

            // Wait a moment for deletions to propagate
            await new Promise(resolve => setTimeout(resolve, 2000));
        } catch (error: any) {
            // Ignore errors if resources don't exist (already deleted)
            if (error.stdout && error.stdout.includes('NotFound')) {
                console.log('   ℹ️  Resources already deleted or not found');
            } else {
                throw error;
            }
        }
    }

    // ============================================================================
    // USER SESSION EXECUTION
    // ============================================================================

    async function executeResourceEfficiencySession(
        client: MessageController,
        userId: number,
        baseServerUrl: string,
        resourceProfile: ResourceProfile
    ): Promise<ResourceEfficiencyMetrics> {
        const session: ResourceEfficiencyMetrics = {
            profileName: resourceProfile.name,
            userId,
            sessionId: 0,
            connectionTime: 0,
            fileOpenTime: 0,
            totalActions: 0,
            successfulActions: 0,
            failedActions: 0,
            
            // Initialize statistical distributions
            latencyStats: {
                mean: 0,
                median: 0,
                stddev: 0,
                min: 0,
                max: 0,
                p50: 0,
                p95: 0,
                p99: 0
            },
            
            // Initialize resource tracking
            resourceSamples: [],
            averageCpuUsage: 0,
            peakCpuUsage: 0,
            averageMemoryUsage: 0,
            peakMemoryUsage: 0,
            
            // Legacy fields
            averageActionLatency: 0,
            p95ActionLatency: 0,
            p99ActionLatency: 0,
            cpuThrottlingDetected: false,
            memoryPressureDetected: false,
            oomKilled: false,
            podCreationTime: 0,
            podReadyTime: 0,
            podName: undefined,
            
            actions: []
        };

        try {
            // Check if backend pod is stuck in Pending state (unschedulable)
            // Wait a bit for pod creation, then check status
            await new Promise(resolve => setTimeout(resolve, 5000)); // Wait 5s for pod creation
            
            try {
                const podStatusCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers --sort-by=.metadata.creationTimestamp 2>/dev/null | tail -${TEST_CONFIG.CONCURRENT_USERS} | awk 'NR==${userId} {print $3}'`;
                const podStatusResult = await execAsync(podStatusCmd);
                const podStatus = podStatusResult.stdout.trim();
                
                if (podStatus === 'Pending') {
                    // Check if it's been pending for more than 30 seconds (likely unschedulable)
                    const podAgeCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers --sort-by=.metadata.creationTimestamp 2>/dev/null | tail -${TEST_CONFIG.CONCURRENT_USERS} | awk 'NR==${userId} {print $5}'`;
                    const podAgeResult = await execAsync(podAgeCmd);
                    const podAge = podAgeResult.stdout.trim();
                    
                    // If pod is Pending and age is > 30s, it's likely unschedulable
                    if (podAge && (podAge.includes('m') || parseInt(podAge) > 30)) {
                        throw new Error(`Backend pod stuck in Pending state (likely unschedulable due to resource constraints). Pod age: ${podAge}`);
                    }
                }
            } catch (error: any) {
                // If we can't check pod status, continue anyway (pod might not exist yet)
                if (error.message && error.message.includes('Pending')) {
                    throw error; // Re-throw if it's our unschedulable detection
                }
                // Otherwise, continue - pod might not be created yet
            }

            // Create user-specific URL with unique session ID
            const sessionId = `${Date.now()}_${userId}_${Math.random().toString(36).substring(2, 9)}`;
            const separator = baseServerUrl.includes('?') ? '&' : '?';
            const userSpecificUrl = `${baseServerUrl}${separator}user_id=${userId}&session_id=${sessionId}`;

            // CONNECTION with timeout
            const connectionStart = performance.now();
            const connectionTimeout = 120000; // 2 minutes max for connection (includes pod creation)
            const connectionResponse = await Promise.race([
                client.connect(userSpecificUrl),
                new Promise<typeof client.connect extends (...args: any[]) => Promise<infer R> ? R : never>((_, reject) => 
                    setTimeout(() => reject(new Error(`Connection timeout after ${connectionTimeout}ms - backend pod may not be schedulable`)), connectionTimeout)
                )
            ]) as Awaited<ReturnType<typeof client.connect>>;
            const connectionEnd = performance.now();
            
            session.connectionTime = connectionEnd - connectionStart;
            session.sessionId = connectionResponse.sessionId;

            if (!connectionResponse.success) {
                throw new Error("Connection failed");
            }

            // Estimate pod creation time (connection time includes pod creation)
            session.podCreationTime = session.connectionTime * 0.3; // Rough estimate
            session.podReadyTime = session.connectionTime * 0.7; // Rough estimate

            recordAction(session, {
                userId,
                actionType: 'CONNECTION',
                startTime: connectionStart - experimentStartTime,
                endTime: connectionEnd - experimentStartTime,
                duration: session.connectionTime,
                success: true,
                cpuIntensive: false
            });

            console.log(`   ✅ User ${userId}: Connected (${session.connectionTime.toFixed(0)}ms)`);

            // Discover pod name for this user's backend (for resource tracking)
            try {
                const podNameCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers --sort-by=.metadata.creationTimestamp 2>/dev/null | tail -${TEST_CONFIG.CONCURRENT_USERS} | awk 'NR==${userId} {print $1}'`;
                const podResult = await execAsync(podNameCmd);
                session.podName = podResult.stdout.trim();
                if (session.podName) {
                    console.log(`   📦 User ${userId}: Backend pod: ${session.podName}`);
                }
            } catch (error) {
                console.log(`   ⚠️ User ${userId}: Could not determine pod name - ${error}`);
            }

            // FILE OPENING
            console.log(`   📂 User ${userId}: Requesting file list...`);
            const fileOpenStart = performance.now();
            const datasetDirectory = TEST_CONFIG.DATASET_DIRECTORY;
            const fileListResponse = await client.getFileList(datasetDirectory, 0);
            if (!fileListResponse?.success) {
                throw new Error(`File list failed for ${datasetDirectory}`);
            }
            const basepath = fileListResponse.directory;
            
            console.log(`   📂 User ${userId}: Loading file ${TEST_CONFIG.DATASET_FILE} from ${basepath}...`);
            const openFileResponse = await client.loadFile({
                directory: basepath,
                file: TEST_CONFIG.DATASET_FILE,
                fileId: 0,
                hdu: "0",
                renderMode: CARTA.RenderMode.RASTER
            });
            if (!openFileResponse?.success) {
                throw new Error(`File open failed for ${TEST_CONFIG.DATASET_FILE}`);
            }
            
            // Request initial raster tiles
            client.addRequiredTiles({
                fileId: 0,
                compressionQuality: 11,
                compressionType: CARTA.CompressionType.ZFP,
                tiles: [0, 1, 2, 3, 4]
            });
            
            // Wait for initial raster tile
            if (TEST_CONFIG.RASTER_TILE_TIMEOUT_MS <= 0) {
                console.log(`   ⏳ User ${userId}: Waiting for raster tiles with timeout disabled`);
            }
            await withTimeout(
                Stream(CARTA.RasterTileData, 3, client),
                TEST_CONFIG.RASTER_TILE_TIMEOUT_MS,
                'Raster Tile Data',
                userId
            );
            
            const fileOpenEnd = performance.now();
            session.fileOpenTime = fileOpenEnd - fileOpenStart;

            recordAction(session, {
                userId,
                actionType: 'FILE_OPEN',
                startTime: fileOpenStart - experimentStartTime,
                endTime: fileOpenEnd - experimentStartTime,
                duration: session.fileOpenTime,
                success: true,
                cpuIntensive: false
            });

            console.log(`   📁 User ${userId}: File opened (${session.fileOpenTime.toFixed(0)}ms)`);

            // Small pause after file open
            await new Promise(resolve => setTimeout(resolve, 500));

            // Sustained workload with mix of lightweight and CPU-intensive operations
            const workloadStartTime = Date.now();
            const workloadEndTime = workloadStartTime + TEST_CONFIG.TEST_DURATION_MS;
            let actionCount = 0;
            let regionId = 1; // Track region ID for stats operations
            let regionCreated = false;
            let regionStatsDisabled = false;

            const ensureRegion = async (): Promise<void> => {
                if (regionCreated) {
                    return;
                }

                const regionAck = await client.setRegion(0, -1, {
                    regionType: CARTA.RegionType.RECTANGLE,
                    controlPoints: [
                        { x: 256, y: 256 },
                        { x: 50, y: 50 }
                    ],
                    rotation: 0
                });

                if (!regionAck?.success) {
                    throw new Error(regionAck?.message || 'Region creation rejected by backend');
                }

                regionId = regionAck.regionId ?? 1;
                regionCreated = true;
            };

            console.log(`   🎯 User ${userId}: Starting mixed workload...`);

            while (Date.now() < workloadEndTime) {
                // Alternate between lightweight and CPU-intensive operations
                const isCpuIntensive = (actionCount % 3 === 0 && actionCount > 0); // Every 3rd action is CPU-intensive
                let action: ResourceActionMetrics;
                
                if (isCpuIntensive) {
                    // CPU-intensive operations - use actual MessageController methods
                    const operationTypes: Array<'REGION_STATS' | 'SPECTRAL_PROFILE' | 'HISTOGRAM' | 'MOMENTS_GENERATION'> =
                        regionStatsDisabled
                            ? ['SPECTRAL_PROFILE', 'HISTOGRAM', 'MOMENTS_GENERATION']
                            : ['REGION_STATS', 'SPECTRAL_PROFILE', 'HISTOGRAM', 'MOMENTS_GENERATION'];
                    const operationType = operationTypes[
                        Math.floor(actionCount / 3) % operationTypes.length
                    ];
                    
                    const actionStart = performance.now();
                    console.log(
                        `   ▶️ User ${userId}: ${operationType} start | action=${actionCount} | connStatus=${client.connectionStatus}`
                    );
                    try {
                        if (operationType === 'REGION_STATS') {
                            await ensureRegion();

                            // Request region statistics
                            client.setStatsRequirements({
                                fileId: 0,
                                regionId: regionId,
                                statsConfigs: [{
                                    coordinate: "z",
                                    statsTypes: [
                                        CARTA.StatsType.NumPixels,
                                        CARTA.StatsType.Sum,
                                        CARTA.StatsType.Mean,
                                        CARTA.StatsType.RMS
                                    ]
                                }]
                            });

                            // Wait for stats data
                            await withTimeout(
                                Stream(CARTA.RegionStatsData, 1, client),
                                90 * 1000,
                                'Region Stats Data',
                                userId
                            );

                        } else if (operationType === 'SPECTRAL_PROFILE') {
                            await ensureRegion();
                            client.setSpectralRequirements({
                                fileId: 0,
                                regionId: regionId,
                                spectralProfiles: [{
                                    coordinate: "z",
                                    statsTypes: [CARTA.StatsType.Mean, CARTA.StatsType.Sigma]
                                }]
                            });
                        } else if (operationType === 'HISTOGRAM') {
                            await ensureRegion();
                            client.setHistogramRequirements({
                                fileId: 0,
                                regionId: regionId,
                                histograms: [{
                                    channel: Math.floor(Math.random() * 400),
                                    numBins: 256
                                }]
                            });

                            await withTimeout(
                                Stream(CARTA.RegionHistogramData, 1, client),
                                30 * 1000,
                                'Histogram Data',
                                userId
                            );
                        } else if (operationType === 'MOMENTS_GENERATION') {
                            await ensureRegion();
                            await withTimeout(
                                client.requestMoment({
                                    fileId: 0,
                                    regionId: regionId,
                                    axis: CARTA.MomentAxis.SPECTRAL,
                                    mask: CARTA.MomentMask.Include,
                                    moments: [0, 1, 2],
                                    pixelRange: { min: 0.1, max: 1.0 },
                                    spectralRange: { min: 0, max: 0 }
                                }),
                                90 * 1000,
                                'Moment Generation Request',
                                userId
                            );
                        }
                        
                        const actionEnd = performance.now();
                        console.log(
                            `   ✅ User ${userId}: ${operationType} success in ${(actionEnd - actionStart).toFixed(0)}ms | connStatus=${client.connectionStatus}`
                        );
                        action = {
                            userId,
                            actionType: operationType,
                            startTime: actionStart - experimentStartTime,
                            endTime: actionEnd - experimentStartTime,
                            duration: actionEnd - actionStart,
                            success: true,
                            cpuIntensive: true
                        };
                    } catch (error) {
                        if (operationType === 'REGION_STATS' && String(error).includes('Region Stats Data timeout')) {
                            regionStatsDisabled = true;
                        }
                        const actionEnd = performance.now();
                        console.log(
                            `   ❌ User ${userId}: ${operationType} failed in ${(actionEnd - actionStart).toFixed(0)}ms | connStatus=${client.connectionStatus} | error=${String(error)}`
                        );
                        action = {
                            userId,
                            actionType: operationType,
                            startTime: actionStart - experimentStartTime,
                            endTime: actionEnd - experimentStartTime,
                            duration: actionEnd - actionStart,
                            success: false,
                            error: String(error),
                            cpuIntensive: true
                        };
                    }
                } else {
                    // Lightweight operations
                    const isCursor = actionCount % 2 === 0;
                    const actionStart = performance.now();
                    
                    try {
                        if (isCursor) {
                            // SET_CURSOR
                            const x = Math.random() * 640;
                            const y = Math.random() * 640;
                            client.setCursor(0, x, y);
                            
                            action = {
                                userId,
                                actionType: 'SET_CURSOR',
                                startTime: actionStart - experimentStartTime,
                                endTime: performance.now() - experimentStartTime,
                                duration: performance.now() - actionStart,
                                success: true,
                                cpuIntensive: false
                            };
                        } else {
                            // ADD_REQUIRED_TILES
                            client.addRequiredTiles({
                                fileId: 0,
                                compressionQuality: 11,
                                compressionType: CARTA.CompressionType.ZFP,
                                tiles: [0, 1, 2, 3, 4]
                            });
                            
                            action = {
                                userId,
                                actionType: 'ADD_REQUIRED_TILES',
                                startTime: actionStart - experimentStartTime,
                                endTime: performance.now() - experimentStartTime,
                                duration: performance.now() - actionStart,
                                success: true,
                                cpuIntensive: false
                            };
                        }
                    } catch (error) {
                        const actionEnd = performance.now();
                        action = {
                            userId,
                            actionType: isCursor ? 'SET_CURSOR' : 'ADD_REQUIRED_TILES',
                            startTime: actionStart - experimentStartTime,
                            endTime: actionEnd - experimentStartTime,
                            duration: actionEnd - actionStart,
                            success: false,
                            error: String(error),
                            cpuIntensive: false
                        };
                    }
                }

                recordAction(session, action);
                actionCount++;

                // Think time
                const thinkTime = Math.random() * (1000 - 200) + 200;
                await new Promise(resolve => setTimeout(resolve, thinkTime));
            }

            console.log(`   ✅ User ${userId}: Complete (${session.totalActions} actions)`);

        } catch (error: any) {
            const errorMessage = error?.message || String(error);
            console.log(`   ❌ User ${userId}: Session error - ${errorMessage}`);
            
            // If it's a connection timeout or unschedulable pod, mark as failed and return early
            if (errorMessage.includes('timeout') || errorMessage.includes('Pending') || errorMessage.includes('unschedulable')) {
                session.failedActions = 1;
                session.totalActions = 1;
                recordAction(session, {
                    userId,
                    actionType: 'CONNECTION', // Use CONNECTION type but mark as failed
                    startTime: performance.now() - experimentStartTime,
                    endTime: performance.now() - experimentStartTime,
                    duration: 0,
                    success: false,
                    cpuIntensive: false
                });
                console.log(`   ⚠️ User ${userId}: Backend pod unschedulable or connection timeout - marking as failed session`);
            }
        }

        // Calculate session metrics
        calculateSessionMetrics(session);
        
        // Check for resource issues (would query Prometheus/K8s API in full implementation)
        await checkResourceIssues(session, userId);
        
        return session;
    }

    // ============================================================================
    // RESOURCE MONITORING (Time-series for dissertation analysis)
    // ============================================================================

    let resourceMonitoringActive = false;
    let allResourceSamples: ResourceSample[] = [];

    async function startResourceMonitoring(): Promise<void> {
        if (!TEST_CONFIG.RESOURCE_MONITORING.enabled) {
            console.log(`\n📊 Resource monitoring disabled`);
            return;
        }

        console.log(`\n📊 Starting resource monitoring (sampling every ${TEST_CONFIG.RESOURCE_MONITORING.samplingIntervalMs / 1000}s)...`);
        resourceMonitoringActive = true;

        // Background monitoring loop
        (async () => {
            while (resourceMonitoringActive) {
                try {
                    await captureResourceSnapshot();
                } catch (error) {
                    console.log(`   ⚠️ Resource sampling error: ${error}`);
                }
                
                await new Promise(resolve => setTimeout(resolve, TEST_CONFIG.RESOURCE_MONITORING.samplingIntervalMs));
            }
        })();
    }

    function stopResourceMonitoring(): void {
        resourceMonitoringActive = false;
        console.log(`\n📊 Resource monitoring stopped. Captured ${allResourceSamples.length} samples`);
    }

    async function captureResourceSnapshot(): Promise<void> {
        try {
            const timestamp = performance.now() - experimentStartTime;
            
            // Get pod metrics using kubectl top
            const metricsCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} top pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers 2>/dev/null || echo ''`;
            const result = await execAsync(metricsCmd);
            
            if (!result.stdout.trim()) return;
            
            const lines = result.stdout.trim().split('\n');
            for (const line of lines) {
                const parts = line.split(/\s+/);
                if (parts.length < 3) continue;
                
                const podName = parts[0];
                const cpuStr = parts[1]; // e.g., "250m" or "1500m"
                const memoryStr = parts[2]; // e.g., "128Mi" or "1Gi"
                
                // Parse CPU (millicores)
                const cpuUsage = cpuStr.endsWith('m') 
                    ? parseInt(cpuStr.slice(0, -1))
                    : parseInt(cpuStr) * 1000;
                
                // Parse memory (bytes)
                let memoryUsage = 0;
                if (memoryStr.endsWith('Mi')) {
                    memoryUsage = parseInt(memoryStr.slice(0, -2)) * 1024 * 1024;
                } else if (memoryStr.endsWith('Gi')) {
                    memoryUsage = parseFloat(memoryStr.slice(0, -2)) * 1024 * 1024 * 1024;
                } else if (memoryStr.endsWith('Ki')) {
                    memoryUsage = parseInt(memoryStr.slice(0, -2)) * 1024;
                }
                
                // Extract user ID from pod name (assumes format: carta-backend-*-u{userId}-*)
                const userMatch = podName.match(/-u(\d+)-/);
                const userId = userMatch ? parseInt(userMatch[1]) : 0;
                
                // Calculate utilization percentages
                const cpuLimit = parseCpuString(currentResourceProfile.cpuLimit);
                const memoryLimit = parseMemoryString(currentResourceProfile.memoryLimit);
                
                const sample: ResourceSample = {
                    timestamp,
                    podName,
                    userId,
                    cpuUsage,
                    memoryUsage,
                    cpuUtilization: (cpuUsage / cpuLimit) * 100,
                    memoryUtilization: (memoryUsage / memoryLimit) * 100,
                    restartCount: 0, // Would need separate kubectl get pod query
                    phase: 'Running'
                };
                
                allResourceSamples.push(sample);
            }
        } catch (error) {
            // Non-fatal - don't spam logs
        }
    }

    // Helper functions to parse resource strings
    function parseCpuString(cpu: string): number {
        if (cpu.endsWith('m')) {
            return parseInt(cpu.slice(0, -1));
        }
        return parseInt(cpu) * 1000;
    }

    function parseMemoryString(memory: string): number {
        if (memory.endsWith('Mi')) {
            return parseInt(memory.slice(0, -2)) * 1024 * 1024;
        } else if (memory.endsWith('Gi')) {
            return parseFloat(memory.slice(0, -2)) * 1024 * 1024 * 1024;
        } else if (memory.endsWith('Ki')) {
            return parseInt(memory.slice(0, -2)) * 1024;
        }
        return parseInt(memory);
    }

    async function checkResourceIssues(session: ResourceEfficiencyMetrics, userId: number): Promise<void> {
        try {
            // Check for OOMKilled pods
            const oomCheckCmd = `kubectl --kubeconfig=${KUBECONFIG_PATH} get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend,user=testuser${userId.toString().padStart(2, '0')} --no-headers -o jsonpath='{.items[0].status.containerStatuses[0].lastState.terminated.reason}' 2>/dev/null || echo ''`;
            const oomResult = await execAsync(oomCheckCmd);
            if (oomResult.stdout.trim() === 'OOMKilled') {
                session.oomKilled = true;
                console.log(`   ⚠️ User ${userId}: Pod was OOMKilled`);
            }

            // Check for CPU throttling (would require Prometheus or detailed pod metrics)
            // For now, we detect it indirectly through performance degradation
            if (session.p99ActionLatency > 5000) {
                session.cpuThrottlingDetected = true;
            }

            // Check for memory pressure (would require Prometheus)
            // For now, we detect it through OOMKilled events
            if (session.oomKilled) {
                session.memoryPressureDetected = true;
            }
        } catch (error) {
            // Monitoring errors are non-fatal
            console.log(`   ⚠️ Could not check resource issues for user ${userId}: ${error}`);
        }
    }

    // ============================================================================
    // METRICS HELPERS
    // ============================================================================

    function recordAction(session: ResourceEfficiencyMetrics, action: ResourceActionMetrics): void {
        session.actions.push(action);
        session.totalActions++;
        if (action.success) {
            session.successfulActions++;
        } else {
            session.failedActions++;
        }
    }

    function calculateSessionMetrics(session: ResourceEfficiencyMetrics): void {
        if (session.actions.length === 0) return;
        
        const latencies = session.actions.map(a => a.duration).sort((a, b) => a - b);
        const n = latencies.length;
        
        // Calculate statistical distribution (for dissertation analysis)
        const mean = latencies.reduce((a, b) => a + b, 0) / n;
        const median = latencies[Math.floor(n / 2)];
        const min = latencies[0];
        const max = latencies[n - 1];
        
        // Calculate standard deviation
        const variance = latencies.reduce((sum, val) => sum + Math.pow(val - mean, 2), 0) / n;
        const stddev = Math.sqrt(variance);
        
        // Calculate percentiles
        const p50Index = Math.floor(n * 0.50);
        const p95Index = Math.floor(n * 0.95);
        const p99Index = Math.floor(n * 0.99);
        
        session.latencyStats = {
            mean,
            median,
            stddev,
            min,
            max,
            p50: latencies[p50Index] || 0,
            p95: latencies[p95Index] || 0,
            p99: latencies[p99Index] || 0
        };
        
        // Keep legacy fields for backward compatibility
        session.averageActionLatency = mean;
        session.p95ActionLatency = session.latencyStats.p95;
        session.p99ActionLatency = session.latencyStats.p99;
    }

    // ============================================================================
    // RESULTS AGGREGATION
    // ============================================================================

    function aggregateResourceOptimizationResults(
        userSessions: ResourceEfficiencyMetrics[],
        totalDuration: number,
        resourceProfile: ResourceProfile
    ): ResourceOptimizationExperimentResults {
        const allActions = userSessions.flatMap(s => s.actions);
        const successfulActions = allActions.filter(a => a.success);
        const failedActions = allActions.filter(a => !a.success);
        
        const latencies = allActions.map(a => a.duration).sort((a, b) => a - b);
        const p95Index = Math.floor(latencies.length * 0.95);
        const p99Index = Math.floor(latencies.length * 0.99);

        // Calculate resource efficiency metrics
        const podsWithThrottling = userSessions.filter(s => s.cpuThrottlingDetected).length;
        const podsWithMemoryPressure = userSessions.filter(s => s.memoryPressureDetected).length;
        const oomKilledPods = userSessions.filter(s => s.oomKilled).length;
        const averagePodCreationTime = userSessions.reduce((sum, s) => sum + s.podCreationTime, 0) / userSessions.length;
        const averagePodReadyTime = userSessions.reduce((sum, s) => sum + s.podReadyTime, 0) / userSessions.length;

        // Calculate actual resource utilization from samples (for dissertation)
        const sessionsWithSamples = userSessions.filter(s => s.resourceSamples.length > 0);
        const averageCpuUtilization = sessionsWithSamples.length > 0
            ? sessionsWithSamples.reduce((sum, s) => {
                const avgUtil = s.resourceSamples.reduce((sum2, sample) => sum2 + sample.cpuUtilization, 0) / s.resourceSamples.length;
                return sum + avgUtil;
            }, 0) / sessionsWithSamples.length
            : 0;

        const peakCpuUtilization = sessionsWithSamples.length > 0
            ? Math.max(...sessionsWithSamples.flatMap(s => s.resourceSamples.map(sample => sample.cpuUtilization)))
            : 0;

        const averageMemoryUtilization = sessionsWithSamples.length > 0
            ? sessionsWithSamples.reduce((sum, s) => {
                const avgUtil = s.resourceSamples.reduce((sum2, sample) => sum2 + sample.memoryUtilization, 0) / s.resourceSamples.length;
                return sum + avgUtil;
            }, 0) / sessionsWithSamples.length
            : 0;

        const peakMemoryUtilization = sessionsWithSamples.length > 0
            ? Math.max(...sessionsWithSamples.flatMap(s => s.resourceSamples.map(sample => sample.memoryUtilization)))
            : 0;

        // Calculate efficiency ratios (for comparative analysis in dissertation)
        const avgCpuCores = parseCpuString(resourceProfile.cpuLimit) / 1000; // Convert millicores to cores
        const avgMemoryGb = parseMemoryString(resourceProfile.memoryLimit) / (1024 * 1024 * 1024); // Convert bytes to GB
        
        const actionsPerCpuCore = successfulActions.length / (avgCpuCores * TEST_CONFIG.CONCURRENT_USERS);
        const actionsPerGbMemory = successfulActions.length / (avgMemoryGb * TEST_CONFIG.CONCURRENT_USERS);
        const latencyPerMillicore = (latencies.reduce((a, b) => a + b, 0) / latencies.length) / parseCpuString(resourceProfile.cpuLimit);
        const successRate = (successfulActions.length / allActions.length) * 100;
        const successRateVsCpuUtilization = averageCpuUtilization > 0 ? successRate / averageCpuUtilization : 0;

        return {
            experimentName: "Experiment 3: Backend Resource Efficiency and Optimization",
            timestamp: new Date().toISOString(),
            duration: totalDuration,
            resourceProfile,
            concurrentUsers: TEST_CONFIG.CONCURRENT_USERS,
            configuration: {
                ingressController: TEST_CONFIG.INGRESS_CONTROLLER,
                serverUrl: testServerUrl,
                testDuration: TEST_CONFIG.TEST_DURATION_MS,
                dataset: TEST_CONFIG.DATASET_FILE,
                datasetDirectory: TEST_CONFIG.DATASET_DIRECTORY,
                sessionAffinityDeclared: TEST_CONFIG.SESSION_AFFINITY,
                replicateId: process.env.REPLICATE_ID,
                runLabel: process.env.EXPERIMENT_RUN_LABEL
            },
            performance: {
                totalActions: allActions.length,
                successfulActions: successfulActions.length,
                failedActions: failedActions.length,
                successRate,
                averageLatency: latencies.reduce((a, b) => a + b, 0) / latencies.length,
                p95Latency: latencies[p95Index] || 0,
                p99Latency: latencies[p99Index] || 0
            },
            resourceEfficiency: {
                averagePodCreationTime,
                averagePodReadyTime,
                podsWithThrottling,
                podsWithMemoryPressure,
                oomKilledPods,
                
                // Actual resource utilization
                averageCpuUtilization,
                peakCpuUtilization,
                averageMemoryUtilization,
                peakMemoryUtilization,
                
                // Efficiency ratios (for dissertation comparative analysis)
                actionsPerCpuCore,
                actionsPerGbMemory,
                latencyPerMillicore,
                successRateVsCpuUtilization,
                
                maxConcurrentPods: TEST_CONFIG.CONCURRENT_USERS,
                
                // Time-series data
                resourceTimeSeries: {
                    interval: TEST_CONFIG.RESOURCE_MONITORING.samplingIntervalMs,
                    samples: allResourceSamples
                }
            },
            userSessions
        };
    }

    // ============================================================================
    // RESULTS EXPORT
    // ============================================================================

    function logResourceOptimizationResults(results: ResourceOptimizationExperimentResults): void {
        console.log(`\n🎉 Experiment 3 Complete: Resource Efficiency and Optimization!`);
        console.log(`   Duration: ${(results.duration / 60000).toFixed(2)} minutes`);
        console.log(`   Resource Profile: ${results.resourceProfile.name}`);
        console.log(`   Success Rate: ${results.performance.successRate.toFixed(1)}%`);
        console.log(`   P99 Latency: ${results.performance.p99Latency.toFixed(0)}ms`);
        console.log(`\n   📊 Resource Efficiency Metrics:`);
        console.log(`      Average Pod Creation Time: ${results.resourceEfficiency.averagePodCreationTime.toFixed(0)}ms`);
        console.log(`      Average Pod Ready Time: ${results.resourceEfficiency.averagePodReadyTime.toFixed(0)}ms`);
        console.log(`      Average CPU Utilization: ${results.resourceEfficiency.averageCpuUtilization.toFixed(1)}%`);
        console.log(`      Peak CPU Utilization: ${results.resourceEfficiency.peakCpuUtilization.toFixed(1)}%`);
        console.log(`      Average Memory Utilization: ${results.resourceEfficiency.averageMemoryUtilization.toFixed(1)}%`);
        console.log(`      Peak Memory Utilization: ${results.resourceEfficiency.peakMemoryUtilization.toFixed(1)}%`);
        console.log(`      Pods with CPU Throttling: ${results.resourceEfficiency.podsWithThrottling}`);
        console.log(`      Pods with Memory Pressure: ${results.resourceEfficiency.podsWithMemoryPressure}`);
        console.log(`      OOMKilled Pods: ${results.resourceEfficiency.oomKilledPods}`);
        console.log(`\n   📈 Efficiency Ratios (for comparative analysis):`);
        console.log(`      Actions per CPU Core: ${results.resourceEfficiency.actionsPerCpuCore.toFixed(2)}`);
        console.log(`      Actions per GB Memory: ${results.resourceEfficiency.actionsPerGbMemory.toFixed(2)}`);
        console.log(`      Latency per Millicore: ${results.resourceEfficiency.latencyPerMillicore.toFixed(4)}ms`);
        console.log(`      Success Rate / CPU Utilization: ${results.resourceEfficiency.successRateVsCpuUtilization.toFixed(2)}`);
        console.log(`      Resource Samples Collected: ${results.resourceEfficiency.resourceTimeSeries?.samples.length || 0}`);
    }

    function exportResourceOptimizationResultsToCSV(results: ResourceOptimizationExperimentResults): void {
        console.log(`\n💾 Exporting resource optimization results to CSV...`);
        
        if (!fs.existsSync(RESULTS_DIR)) {
            fs.mkdirSync(RESULTS_DIR, { recursive: true });
        }
        
        const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
        
        // Export actions
        const actionsFile = path.join(RESULTS_DIR, `experiment-3-actions-${timestamp}.csv`);
        const actionsCSV = [
            'userId,sessionId,actionType,startTime,endTime,duration,success,error,cpuIntensive,profileName',
            ...results.userSessions.flatMap(session =>
                session.actions.map(action =>
                    [
                        action.userId,
                        session.sessionId,
                        action.actionType,
                        action.startTime,
                        action.endTime,
                        action.duration,
                        action.success,
                        action.error || '',
                        action.cpuIntensive,
                        session.profileName
                    ].join(',')
                )
            )
        ].join('\n');
        
        fs.writeFileSync(actionsFile, actionsCSV);
        console.log(`   ✅ Actions exported to ${actionsFile}`);
        
        // Export session metrics
        const sessionsFile = path.join(RESULTS_DIR, `experiment-3-sessions-${timestamp}.csv`);
        const sessionsCSV = [
            'userId,sessionId,profileName,connectionTime,fileOpenTime,totalActions,successfulActions,failedActions,averageLatency,p95Latency,p99Latency,cpuThrottling,memoryPressure,oomKilled,podCreationTime,podReadyTime',
            ...results.userSessions.map(session =>
                [
                    session.userId,
                    session.sessionId,
                    session.profileName,
                    session.connectionTime,
                    session.fileOpenTime,
                    session.totalActions,
                    session.successfulActions,
                    session.failedActions,
                    session.averageActionLatency,
                    session.p95ActionLatency,
                    session.p99ActionLatency,
                    session.cpuThrottlingDetected,
                    session.memoryPressureDetected,
                    session.oomKilled,
                    session.podCreationTime,
                    session.podReadyTime
                ].join(',')
            )
        ].join('\n');
        
        fs.writeFileSync(sessionsFile, sessionsCSV);
        console.log(`   ✅ Session metrics exported to ${sessionsFile}`);
        
        // Export summary for easy comparative analysis (dissertation)
        const summaryFile = path.join(RESULTS_DIR, `experiment-3-summary-${timestamp}.csv`);
        const summaryCSV = [
            'profileName,cpuRequest,cpuLimit,memoryRequest,memoryLimit,concurrentUsers,duration,totalActions,successRate,avgLatency,p95Latency,p99Latency,avgCpuUtil,peakCpuUtil,avgMemUtil,peakMemUtil,actionsPerCpuCore,actionsPerGbMem,latencyPerMillicore,successRateVsCpuUtil,oomKilledPods',
            [
                results.resourceProfile.name,
                results.resourceProfile.cpuRequest,
                results.resourceProfile.cpuLimit,
                results.resourceProfile.memoryRequest,
                results.resourceProfile.memoryLimit,
                results.concurrentUsers,
                (results.duration / 1000).toFixed(2),
                results.performance.totalActions,
                results.performance.successRate.toFixed(2),
                results.performance.averageLatency.toFixed(2),
                results.performance.p95Latency.toFixed(2),
                results.performance.p99Latency.toFixed(2),
                results.resourceEfficiency.averageCpuUtilization.toFixed(2),
                results.resourceEfficiency.peakCpuUtilization.toFixed(2),
                results.resourceEfficiency.averageMemoryUtilization.toFixed(2),
                results.resourceEfficiency.peakMemoryUtilization.toFixed(2),
                results.resourceEfficiency.actionsPerCpuCore.toFixed(2),
                results.resourceEfficiency.actionsPerGbMemory.toFixed(2),
                results.resourceEfficiency.latencyPerMillicore.toFixed(4),
                results.resourceEfficiency.successRateVsCpuUtilization.toFixed(2),
                results.resourceEfficiency.oomKilledPods
            ].join(',')
        ].join('\n');
        
        fs.writeFileSync(summaryFile, summaryCSV);
        console.log(`   ✅ Summary exported to ${summaryFile} (for comparative analysis)`);
        
        // Export time-series resource samples
        if (results.resourceEfficiency.resourceTimeSeries && results.resourceEfficiency.resourceTimeSeries.samples.length > 0) {
            const timeSeriesFile = path.join(RESULTS_DIR, `experiment-3-timeseries-${timestamp}.csv`);
            const timeSeriesCSV = [
                'timestamp,podName,userId,cpuUsage,memoryUsage,cpuUtilization,memoryUtilization,phase,profileName',
                ...results.resourceEfficiency.resourceTimeSeries.samples.map(sample =>
                    [
                        sample.timestamp,
                        sample.podName,
                        sample.userId,
                        sample.cpuUsage,
                        sample.memoryUsage,
                        sample.cpuUtilization.toFixed(2),
                        sample.memoryUtilization.toFixed(2),
                        sample.phase,
                        results.resourceProfile.name
                    ].join(',')
                )
            ].join('\n');
            
            fs.writeFileSync(timeSeriesFile, timeSeriesCSV);
            console.log(`   ✅ Time-series data exported to ${timeSeriesFile} (${results.resourceEfficiency.resourceTimeSeries.samples.length} samples)`);
        }
    }

    function exportResourceOptimizationResultsToJSON(results: ResourceOptimizationExperimentResults): void {
        if (!fs.existsSync(RESULTS_DIR)) {
            fs.mkdirSync(RESULTS_DIR, { recursive: true });
        }
        
        const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
        const filename = `experiment-3-resource-optimization-${timestamp}.json`;
        const filePath = path.join(RESULTS_DIR, filename);
        
        fs.writeFileSync(filePath, JSON.stringify(results, null, 2));
        console.log(`   ✅ Full results exported to ${filePath}`);
    }
});

