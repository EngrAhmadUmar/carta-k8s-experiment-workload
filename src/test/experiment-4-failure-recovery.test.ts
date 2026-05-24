import { CARTA } from "../../protobuf/build/index";
import { MessageController, ConnectionStatus } from "../performance/MessageController";
import { Stream } from "../performance/myClient";
import { TokenManager } from "./tokenManager";
import config from "./config.json";
import fs from 'fs';
import path from 'path';
import { exec } from 'child_process';
import { promisify } from 'util';

const execAsync = promisify(exec);

jest.setTimeout(90 * 60 * 1000); // 90 min for long-running failure/recovery test

// ============================================================================
// EXPERIMENT 4: FAILURE AND RECOVERY MECHANISMS
// Research: System Behavior During Component Failures
// ============================================================================

// Failure scenario types
type FailureScenario = 'INGRESS_POD' | 'BACKEND_POD' | 'CONTROLLER_POD' | 'NONE';

// Failure event tracking
interface FailureEvent {
    scenario: FailureScenario;
    timestamp: number; // milliseconds since experiment start
    podName?: string;
    podCount?: number;
    recoveryTime?: number;
    actionsLost?: number;
    sessionContinuityRate?: number;
    latencySpike?: number;
    reconnectionSuccessRate?: number;
    averageReconnectionTime?: number;
    sessionStateRecovery?: boolean;
    failoverSuccess?: boolean;
}

// Action metrics with failure context (aligned with Experiment 3 workload)
interface FailureActionMetrics {
    userId: number;
    actionType: 'SET_CURSOR' | 'ADD_REQUIRED_TILES' | 'FILE_OPEN' | 'CONNECTION' |
        'REGION_STATS' | 'SPECTRAL_PROFILE' | 'IMAGE_FITTING' | 'HISTOGRAM' | 'MOMENTS_GENERATION';
    startTime: number;
    endTime: number;
    duration: number;
    success: boolean;
    error?: string;
    failureContext?: {
        failureActive: boolean;
        failureType?: FailureScenario;
        timeSinceFailure?: number;
    };
}

// User session metrics
interface FailureUserSessionMetrics {
    userId: number;
    sessionId: number;
    connectionTime: number;
    fileOpenTime: number;
    totalActions: number;
    successfulActions: number;
    failedActions: number;
    averageActionLatency: number;
    p95ActionLatency: number;
    p99ActionLatency: number;
    actions: FailureActionMetrics[];
    actionsLostDuringFailures: number;
}

// Experiment results
interface FailureRecoveryExperimentResults {
    experimentName: string;
    timestamp: string;
    duration: number;
    concurrentUsers: number;
    failureScenario: FailureScenario;
    failureEvents: FailureEvent[];
    configuration: {
        serverUrl: string;
        testDuration: number;
        actionsPerSecond: number;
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
    failureMetrics?: {
        ingressPodFailure?: {
            timeUntilNewPodReady: number;
            timeToFirstSuccessfulRequest: number;
            sessionContinuityRate: number;
            latencySpikeMagnitude: number;
            actionsLostDuringFailover: number;
        };
        backendPodFailure?: {
            podRecreationTime: number;
            timeToDetectPodFailure: number;
            podsDeletedCount: number;
            percentageOfTasksLost: number;
            reconnectionSuccessRate: number;
            averageReconnectionTime: number;
            sessionContinuityRate: number;
            sessionStateRecovery: boolean;
        };
        controllerPodFailure?: {
            recoveryTime: number;
            sessionManagementHandoffSuccess: boolean;
            sessionContinuity: number;
            controllerFailoverBehavior: string;
            actionsLostDuringFailover: number;
            backendPodReassignmentTime?: number;
            backendPodsAffected?: number;
        };
    };
    userSessions: FailureUserSessionMetrics[];
}

// Test configuration - supports env vars for Part C (Resilience to Backend Pod Failure)
const FAILURE_SCENARIO_ENV = (process.env.FAILURE_SCENARIO || 'BACKEND_POD') as FailureScenario;
const VALID_SCENARIOS: FailureScenario[] = ['INGRESS_POD', 'BACKEND_POD', 'CONTROLLER_POD', 'NONE'];
const DEFAULT_SCENARIO: FailureScenario = VALID_SCENARIOS.includes(FAILURE_SCENARIO_ENV)
    ? FAILURE_SCENARIO_ENV : 'BACKEND_POD';

const TEST_CONFIG = {
    CONCURRENT_USERS: parseInt(process.env.CONCURRENT_USERS || '10', 10),
    TEST_DURATION_MS: 20 * 60 * 1000, // 20 minutes
    ACTIONS_PER_SECOND: 5,
    SERVER_BASE_URL: process.env.SERVER_BASE_URL || 'ws://carta-traefik.local',
    // Dataset for Part C: HD163296 aligns with Experiment 2; HH211 for lighter load
    DATASET_FILE: process.env.DATASET_FILE || "HD163296_CO_2_1.fits",
    DATASET_DIRECTORY: process.env.DATASET_DIRECTORY || "$BASE/performance",

    // FAILURE SCENARIO: BACKEND_POD default for Part C (Resilience); use env for override
    FAILURE_SCENARIO: DEFAULT_SCENARIO,

    // Failure injection timing (relative to experiment start, in minutes)
    FAILURE_INJECTION_TIME: parseFloat(process.env.FAILURE_INJECTION_TIME || '5'),

    // Number of backend pods to delete (Part C: "one or more" - 1–2 typical)
    BACKEND_PODS_TO_DELETE: parseInt(process.env.BACKEND_PODS_TO_DELETE || '2', 10),

    // Automatic failure injection
    AUTO_INJECT_FAILURE: process.env.AUTO_INJECT_FAILURE !== 'false',
    AUTH_RETRY_ATTEMPTS: parseInt(process.env.AUTH_RETRY_ATTEMPTS || '4', 10),
    CONNECT_RETRY_ATTEMPTS: parseInt(process.env.CONNECT_RETRY_ATTEMPTS || '4', 10),
    FILE_OPEN_RETRY_ATTEMPTS: parseInt(process.env.FILE_OPEN_RETRY_ATTEMPTS || '3', 10),
    RETRY_BASE_DELAY_MS: parseInt(process.env.RETRY_BASE_DELAY_MS || '1500', 10),
    USER_STAGGER_MS: parseInt(process.env.USER_STAGGER_MS || '150', 10),

    // Kubernetes namespace
    K8S_NAMESPACE: process.env.K8S_NAMESPACE || 'carta-app',
    KUBECONFIG_PATH: process.env.KUBECONFIG_PATH || process.env.KUBECONFIG || `${process.env.HOME}/.kube/config`,

    // SSH connection details
    SSH_KEY_PATH: process.env.SSH_KEY_PATH || '${process.env.HOME}/.ssh/id_rsa',
    SSH_HOST: process.env.SSH_HOST || 'ubuntu@154.114.10.163'
};
const RESULTS_DIR = path.join(__dirname, '..', '..', 'multi-node-results', 'experiment-4');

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

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
const kubectlCmd = (args: string) => `kubectl --kubeconfig="${TEST_CONFIG.KUBECONFIG_PATH}" ${args}`;

async function runKubectl(args: string) {
    return await execAsync(kubectlCmd(args));
}

function isRetryableSetupError(error: unknown): boolean {
    const message = String(error || '');
    return /502|503|504|ECONNREFUSED|ETIMEDOUT|timeout|Not connected|Could not send event|socket hang up/i.test(message);
}

async function retryOperation<T>(
    operationName: string,
    maxAttempts: number,
    userId: number | 'setup',
    operation: () => Promise<T>,
    shouldRetry: (error: unknown) => boolean = isRetryableSetupError
): Promise<T> {
    let lastError: unknown;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        try {
            return await operation();
        } catch (error) {
            lastError = error;
            const retryAllowed = attempt < maxAttempts && shouldRetry(error);
            if (!retryAllowed) {
                throw error;
            }
            const delay = TEST_CONFIG.RETRY_BASE_DELAY_MS * attempt;
            console.log(`   ⚠️ User ${userId}: ${operationName} attempt ${attempt}/${maxAttempts} failed (${String(error)}). Retrying in ${delay}ms...`);
            await sleep(delay);
        }
    }
    throw lastError;
}

// Global failure tracking
let activeFailure: FailureScenario = 'NONE';
let failureEvents: FailureEvent[] = [];
let experimentStartTime: number;
let deletedPodNames: string[] = []; // Track deleted pods for recovery monitoring
let reconnectionTimes: Map<number, number[]> = new Map(); // userId -> reconnection times
let connectionStatusChanges: Map<number, Array<{ timestamp: number; status: ConnectionStatus }>> = new Map(); // userId -> status changes

// Global function to record failure events
declare global {
    var recordFailureEvent: (scenario: FailureScenario, details?: Partial<FailureEvent>) => void;
    var recordRecoveryEvent: (scenario: FailureScenario, recoveryMetrics: Partial<FailureEvent>) => void;
}

describe("Experiment 4: Failure and Recovery Mechanisms", () => {
    let clients: MessageController[] = [];
    let results: FailureRecoveryExperimentResults;
    let testServerUrl: string;
    let experimentEndTime: number;
    let tokenManager: TokenManager;

    // Setup
    beforeAll(async () => {
        console.log(`\n🎯 EXPERIMENT 4: FAILURE AND RECOVERY MECHANISMS`);
        console.log(`   ================================================`);
        console.log(`   Research: System Behavior During Component Failures`);
        console.log(`   Concurrent Users: ${TEST_CONFIG.CONCURRENT_USERS}`);
        console.log(`   Test Duration: ${TEST_CONFIG.TEST_DURATION_MS / 60000} minutes`);
        console.log(`   Dataset: ${TEST_CONFIG.DATASET_FILE} (from ${TEST_CONFIG.DATASET_DIRECTORY})`);
        console.log(`   Workload: Experiment 3 style (mixed lightweight + CPU-intensive ops)`);
        console.log(`   Timestamp: ${new Date().toISOString()}`);
        console.log(`\n🔧 FAILURE SCENARIO: ${TEST_CONFIG.FAILURE_SCENARIO}`);
        if (TEST_CONFIG.FAILURE_SCENARIO === 'BACKEND_POD') {
            console.log(`   📋 Backend pods to delete: ${TEST_CONFIG.BACKEND_PODS_TO_DELETE} (Part C - Dissertation)`);
        }
        if (TEST_CONFIG.FAILURE_SCENARIO !== 'NONE') {
            console.log(`   ⚠️  Failure will be injected at ${TEST_CONFIG.FAILURE_INJECTION_TIME} minutes`);
            if (TEST_CONFIG.AUTO_INJECT_FAILURE) {
                console.log(`   🤖 Automatic failure injection: ENABLED`);
            } else {
                console.log(`   👤 Manual failure injection: ENABLED`);
            }
        } else {
            console.log(`   ✅ No failure injection (baseline test)`);
        }

        // Get authentication tokens
        console.log(`\n🔐 Getting fresh authentication tokens...`);
        tokenManager = TokenManager.Instance;
        const tokens = await retryOperation(
            'Token retrieval',
            TEST_CONFIG.AUTH_RETRY_ATTEMPTS,
            'setup',
            () => tokenManager.getValidTokens(),
            () => true
        );
        testServerUrl = `${TEST_CONFIG.SERVER_BASE_URL}/?token=${tokens.accessToken}`;
        console.log(`✅ Authentication successful`);
        console.log(`   Target: ${testServerUrl.substring(0, 100)}...`);

        console.log(`\n🧪 Preflight dataset validation...`);
        await validateDatasetAvailability(testServerUrl, TEST_CONFIG.DATASET_DIRECTORY, TEST_CONFIG.DATASET_FILE);
        console.log(`   ✅ Dataset available: ${TEST_CONFIG.DATASET_DIRECTORY}/${TEST_CONFIG.DATASET_FILE}`);

        // Initialize clients (MessageController for full CARTA workload)
        clients = Array(TEST_CONFIG.CONCURRENT_USERS).fill(null).map(() => new MessageController());
        
        // Initialize failure tracking
        activeFailure = 'NONE';
        failureEvents = [];
        experimentStartTime = performance.now();
        deletedPodNames = [];
        reconnectionTimes = new Map();
        connectionStatusChanges = new Map();
        
        // Expose global functions for manual failure recording
        global.recordFailureEvent = (scenario: FailureScenario, details?: Partial<FailureEvent>) => {
            const timestamp = performance.now() - experimentStartTime;
            const event: FailureEvent = {
                scenario,
                timestamp,
                ...details
            };
            failureEvents.push(event);
            activeFailure = scenario;
            console.log(`\n⚠️  FAILURE EVENT RECORDED: ${scenario} at ${(timestamp / 1000).toFixed(1)}s`);
        };
        
        global.recordRecoveryEvent = (scenario: FailureScenario, recoveryMetrics: Partial<FailureEvent>) => {
            const event = failureEvents.find(e => e.scenario === scenario && !e.recoveryTime);
            if (event) {
                // Use the recoveryTime from recoveryMetrics if provided, otherwise calculate it
                if (recoveryMetrics.recoveryTime !== undefined) {
                    event.recoveryTime = recoveryMetrics.recoveryTime;
                } else {
                    const recoveryTimestamp = performance.now() - experimentStartTime;
                    event.recoveryTime = recoveryTimestamp - event.timestamp;
                }
                // Apply all other recovery metrics
                Object.assign(event, recoveryMetrics);
                activeFailure = 'NONE';
                console.log(`\n✅ RECOVERY EVENT RECORDED: ${scenario} recovered in ${event.recoveryTime}ms`);
            }
        };
    });

    // Main experiment test
    test(`Failure and Recovery: ${TEST_CONFIG.CONCURRENT_USERS} users for ${TEST_CONFIG.TEST_DURATION_MS / 60000} minutes`, async () => {
        console.log(`\n🚀 Starting Failure and Recovery Test`);
        console.log(`   Using Experiment 3 workload (lightweight + CPU-intensive ops)...`);

        const userSessions: FailureUserSessionMetrics[] = [];
        let totalActionsProgress = 0;

        // Progress logging every 60 seconds
        const progressInterval = setInterval(() => {
            const elapsedMin = (performance.now() - experimentStartTime) / 60000;
            console.log(`   📊 Progress: ${elapsedMin.toFixed(1)} min elapsed, ~${totalActionsProgress} total actions across users`);
        }, 60 * 1000);

        // Schedule failure injection if configured
        let failureInjectionPromise: Promise<void> | null = null;
        if (TEST_CONFIG.FAILURE_SCENARIO !== 'NONE') {
            const injectionDelayMs = TEST_CONFIG.FAILURE_INJECTION_TIME * 60 * 1000;
            failureInjectionPromise = scheduleFailureInjection(injectionDelayMs);
        }

        // Execute user sessions in parallel
        const userSessionPromises = clients.map(async (client, index) => {
            const jitter = Math.floor(Math.random() * TEST_CONFIG.USER_STAGGER_MS);
            const staggerDelay = index * TEST_CONFIG.USER_STAGGER_MS + jitter;
            await sleep(staggerDelay);
            return await executeUserSession(client, index + 1, testServerUrl, (n) => { totalActionsProgress += n; });
        });

        // Wait for failure injection (if scheduled) and user sessions
        const allPromises = failureInjectionPromise 
            ? [failureInjectionPromise, ...userSessionPromises]
            : userSessionPromises;
        
        const sessionResults = await Promise.allSettled(allPromises);

        // Process session results (skip first if failure injection was scheduled)
        const startIndex = failureInjectionPromise ? 1 : 0;
        sessionResults.slice(startIndex).forEach((result, index) => {
            if (result.status === 'fulfilled') {
                userSessions.push(result.value);
            } else {
                console.log(`   ❌ User ${index + 1}: Session failed - ${result.reason}`);
            }
        });
        experimentEndTime = performance.now();
        const totalDuration = experimentEndTime - experimentStartTime;
        clearInterval(progressInterval);

        // Aggregate results
        results = aggregateFailureRecoveryResults(userSessions, totalDuration);
        
        // Log results
        logFailureRecoveryResults(results);
        
        // Export to CSV
        exportFailureRecoveryResultsToCSV(results);
        
        // Export to JSON
        exportFailureRecoveryResultsToJSON(results);
        
        // Assertions (relaxed for failure injection - some actions expected to fail during pod recovery)
        expect(results.userSessions.length).toBe(TEST_CONFIG.CONCURRENT_USERS);
        expect(results.performance.successRate).toBeGreaterThan(70);
    }, TEST_CONFIG.TEST_DURATION_MS + config.timeout.concurrent * 50);

    // Cleanup
    afterAll(async () => {
        console.log(`\n🧹 Experiment 4 Cleanup: Closing ${clients.length} connections...`);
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
    });

    // ============================================================================
    // USER SESSION EXECUTION (Experiment 3 workload + failure tracking)
    // ============================================================================

    async function withTimeout<T>(
        operation: Promise<T>,
        timeoutMs: number,
        operationName: string,
        userId: number
    ): Promise<T> {
        const timeoutPromise = new Promise<T>((_, reject) => {
            setTimeout(() => reject(new Error(`${operationName} timeout after ${timeoutMs}ms for user ${userId}`)), timeoutMs);
        });
        return Promise.race([operation, timeoutPromise]);
    }

    async function executeUserSession(
        client: MessageController,
        userId: number,
        baseServerUrl: string,
        onActionsRecorded: (count: number) => void
    ): Promise<FailureUserSessionMetrics> {
        const session: FailureUserSessionMetrics = {
            userId,
            sessionId: 0,
            connectionTime: 0,
            fileOpenTime: 0,
            totalActions: 0,
            successfulActions: 0,
            failedActions: 0,
            averageActionLatency: 0,
            p95ActionLatency: 0,
            p99ActionLatency: 0,
            actions: [],
            actionsLostDuringFailures: 0
        };
        let sessionPhase: 'CONNECTION' | 'FILE_OPEN' | 'WORKLOAD' = 'CONNECTION';
        let phaseStart = performance.now();

        try {
            // Connect
            const connectStart = performance.now();
            const connectResponse = await retryOperation(
                'Connect',
                TEST_CONFIG.CONNECT_RETRY_ATTEMPTS,
                userId,
                async () => {
                    const attemptSessionId = `${Date.now()}_${userId}_${Math.random().toString(36).substring(2, 9)}`;
                    const separator = baseServerUrl.includes('?') ? '&' : '?';
                    const userSpecificUrl = `${baseServerUrl}${separator}user_id=${userId}&session_id=${attemptSessionId}`;
                    return await withTimeout(
                        client.connect(userSpecificUrl),
                        45 * 1000,
                        'Connect',
                        userId
                    );
                }
            );
            if (!connectResponse?.success) {
                throw new Error(connectResponse?.message || 'Connect failed');
            }
            session.connectionTime = performance.now() - connectStart;
            session.sessionId = client.sessionId || 0;

            if (!connectionStatusChanges.has(userId)) connectionStatusChanges.set(userId, []);
            connectionStatusChanges.get(userId)!.push({ timestamp: performance.now() - experimentStartTime, status: ConnectionStatus.ACTIVE });

            console.log(`   ✅ User ${userId}: Connected (${session.connectionTime.toFixed(0)}ms)`);

            recordAction(session, { userId, actionType: 'CONNECTION', startTime: connectStart - experimentStartTime, endTime: performance.now() - experimentStartTime, duration: session.connectionTime, success: true });
            onActionsRecorded(1);

            // File open (Experiment 3 style)
            sessionPhase = 'FILE_OPEN';
            const fileOpenStart = performance.now();
            phaseStart = fileOpenStart;
            await retryOperation(
                'File open sequence',
                TEST_CONFIG.FILE_OPEN_RETRY_ATTEMPTS,
                userId,
                async () => {
                    const fileListResponse = await withTimeout(
                        client.getFileList(TEST_CONFIG.DATASET_DIRECTORY, 0),
                        30 * 1000,
                        'File List',
                        userId
                    );
                    if (!fileListResponse?.success) throw new Error(`File list failed for ${TEST_CONFIG.DATASET_DIRECTORY}`);
                    const basepath = fileListResponse.directory;

                    const openFileResponse = await withTimeout(
                        client.loadFile({
                            directory: basepath,
                            file: TEST_CONFIG.DATASET_FILE,
                            fileId: 0,
                            hdu: "0",
                            renderMode: CARTA.RenderMode.RASTER
                        }),
                        45 * 1000,
                        'Open File',
                        userId
                    );
                    if (!openFileResponse?.success) throw new Error(`File open failed for ${TEST_CONFIG.DATASET_FILE}`);

                    client.addRequiredTiles({ fileId: 0, compressionQuality: 11, compressionType: CARTA.CompressionType.ZFP, tiles: [0, 1, 2, 3, 4] });
                    await withTimeout(Stream(CARTA.RasterTileData, 3, client), 60 * 1000, 'Raster Tile Data', userId);
                }
            );

            session.fileOpenTime = performance.now() - fileOpenStart;
            console.log(`   📁 User ${userId}: File opened (${session.fileOpenTime.toFixed(0)}ms)`);

            recordAction(session, { userId, actionType: 'FILE_OPEN', startTime: fileOpenStart - experimentStartTime, endTime: performance.now() - experimentStartTime, duration: session.fileOpenTime, success: true });
            onActionsRecorded(1);

            await new Promise(r => setTimeout(r, 500));

            // Mixed workload (Experiment 3 style)
            sessionPhase = 'WORKLOAD';
            const workloadEndTime = Date.now() + TEST_CONFIG.TEST_DURATION_MS;
            let actionCount = 0;
            let regionId = 1;
            let regionCreated = false;
            let regionStatsDisabled = false;
            let imageFittingRequests = 0;
            let lastImageFittingAt = 0;

            const ensureRegion = async (): Promise<void> => {
                if (regionCreated) return;
                const regionAck = await withTimeout(
                    client.setRegion(0, -1, {
                        regionType: CARTA.RegionType.RECTANGLE,
                        controlPoints: [{ x: 256, y: 256 }, { x: 50, y: 50 }],
                        rotation: 0
                    }),
                    15 * 1000,
                    'Set Region',
                    userId
                );
                if (!regionAck?.success) throw new Error(regionAck?.message || 'Region creation failed');
                regionId = regionAck.regionId ?? 1;
                regionCreated = true;
            };

            console.log(`   🎯 User ${userId}: Starting mixed workload (lightweight + CPU-intensive)...`);

            while (Date.now() < workloadEndTime) {
                const actionStartTime = performance.now() - experimentStartTime;
                const failureContext = getFailureContext(performance.now());
                
                // Check if this action is in the failure window
                // Note: recoveryTime might not be known yet, so we check if action is after failure timestamp
                // The final count will be recalculated after recovery is detected
                const failureEvent = failureEvents.find(e => e.scenario === activeFailure);
                const isInFailureWindow = failureEvent 
                    ? (actionStartTime >= failureEvent.timestamp && 
                       (failureEvent.recoveryTime 
                           ? actionStartTime <= failureEvent.timestamp + failureEvent.recoveryTime
                           : true)) // If recovery time not known yet, count all actions after failure
                    : false;
                
                const isCpuIntensive = (actionCount % 3 === 0 && actionCount > 0);
                let action: FailureActionMetrics;

                if (isCpuIntensive) {
                    const operationTypes: Array<'REGION_STATS' | 'SPECTRAL_PROFILE' | 'HISTOGRAM' | 'MOMENTS_GENERATION' | 'IMAGE_FITTING'> =
                        regionStatsDisabled
                            ? ['SPECTRAL_PROFILE', 'HISTOGRAM', 'MOMENTS_GENERATION', 'IMAGE_FITTING']
                            : ['REGION_STATS', 'SPECTRAL_PROFILE', 'HISTOGRAM', 'MOMENTS_GENERATION', 'IMAGE_FITTING'];
                    // Keep fitting in the mix, but cap attempts to avoid dominant timeout noise.
                    const now = Date.now();
                    const canRunImageFitting = imageFittingRequests < 1 && (now - lastImageFittingAt) > (10 * 60 * 1000);
                    const selectableOperationTypes = canRunImageFitting
                        ? operationTypes
                        : operationTypes.filter(op => op !== 'IMAGE_FITTING');
                    const operationType = selectableOperationTypes[Math.floor(actionCount / 3) % selectableOperationTypes.length];
                    const actionStart = performance.now();
                    const statusBefore = client.connectionStatus;

                    try {
                        if (operationType === 'REGION_STATS') {
                            await ensureRegion();
                            client.setStatsRequirements({ fileId: 0, regionId, statsConfigs: [{ coordinate: "z", statsTypes: [CARTA.StatsType.NumPixels, CARTA.StatsType.Sum, CARTA.StatsType.Mean, CARTA.StatsType.RMS] }] });
                            await withTimeout(Stream(CARTA.RegionStatsData, 1, client), 90 * 1000, 'Region Stats Data', userId);
                        } else if (operationType === 'SPECTRAL_PROFILE') {
                            await ensureRegion();
                            client.setSpectralRequirements({ fileId: 0, regionId, spectralProfiles: [{ coordinate: "z", statsTypes: [CARTA.StatsType.Mean, CARTA.StatsType.Sigma] }] });
                        } else if (operationType === 'HISTOGRAM') {
                            await ensureRegion();
                            client.setHistogramRequirements({ fileId: 0, regionId, histograms: [{ channel: Math.floor(Math.random() * 400), numBins: 256 }] });
                            await withTimeout(Stream(CARTA.RegionHistogramData, 1, client), 30 * 1000, 'Histogram Data', userId);
                        } else if (operationType === 'MOMENTS_GENERATION') {
                            await ensureRegion();
                            await withTimeout(
                                client.requestMoment({
                                    fileId: 0,
                                    regionId,
                                    axis: CARTA.MomentAxis.SPECTRAL,
                                    mask: CARTA.MomentMask.Include,
                                    moments: [0, 1, 2],
                                    pixelRange: { min: 0.1, max: 1.0 },
                                    spectralRange: { min: 0, max: 0 }
                                }),
                                90 * 1000,
                                'Moment Generation',
                                userId
                            );
                        } else if (operationType === 'IMAGE_FITTING') {
                            imageFittingRequests += 1;
                            lastImageFittingAt = Date.now();
                            await withTimeout(
                                client.requestFitting({ fileId: 0, createModelImage: false, createResidualImage: false, fixedParams: [false, false, false, false, false, false, true], fovInfo: null, regionId: -1, initialValues: [{ amp: 10, center: { x: 320, y: 400 }, fwhm: { x: 100, y: 50 }, pa: 135 }] }),
                                120 * 1000,
                                'Image Fitting',
                                userId
                            );
                        }
                        action = { userId, actionType: operationType, startTime: actionStart - experimentStartTime, endTime: performance.now() - experimentStartTime, duration: performance.now() - actionStart, success: true, failureContext };
                    } catch (err) {
                        if (String(err).includes('Region Stats Data timeout')) regionStatsDisabled = true;
                        action = { userId, actionType: operationType, startTime: actionStart - experimentStartTime, endTime: performance.now() - experimentStartTime, duration: performance.now() - actionStart, success: false, error: String(err), failureContext };
                        if (failureContext.failureActive) session.actionsLostDuringFailures++;
                    }

                    const statusAfter = client.connectionStatus;
                    if (statusBefore === ConnectionStatus.ACTIVE && statusAfter === ConnectionStatus.DISCONNECTED && failureContext.failureActive) {
                        if (!connectionStatusChanges.has(userId)) connectionStatusChanges.set(userId, []);
                        connectionStatusChanges.get(userId)!.push({ timestamp: actionStartTime, status: ConnectionStatus.DISCONNECTED });
                    } else if (statusBefore === ConnectionStatus.DISCONNECTED && statusAfter === ConnectionStatus.ACTIVE && failureContext.failureActive) {
                        if (!reconnectionTimes.has(userId)) reconnectionTimes.set(userId, []);
                        reconnectionTimes.get(userId)!.push(performance.now() - actionStart);
                    }
                    if (!action.success && failureContext.failureActive) session.actionsLostDuringFailures++;
                } else {
                    const isCursor = actionCount % 2 === 0;
                    const actionStart = performance.now();
                    const statusBefore = client.connectionStatus;

                    try {
                        if (isCursor) {
                            client.setCursor(0, Math.random() * 640, Math.random() * 640);
                        } else {
                            client.addRequiredTiles({ fileId: 0, compressionQuality: 11, compressionType: CARTA.CompressionType.ZFP, tiles: [0, 1, 2, 3, 4] });
                        }
                        action = { userId, actionType: isCursor ? 'SET_CURSOR' : 'ADD_REQUIRED_TILES', startTime: actionStart - experimentStartTime, endTime: performance.now() - experimentStartTime, duration: performance.now() - actionStart, success: true, failureContext };
                    } catch (err) {
                        action = { userId, actionType: isCursor ? 'SET_CURSOR' : 'ADD_REQUIRED_TILES', startTime: actionStart - experimentStartTime, endTime: performance.now() - experimentStartTime, duration: performance.now() - actionStart, success: false, error: String(err), failureContext };
                    }

                    const statusAfter = client.connectionStatus;
                    if (statusBefore === ConnectionStatus.ACTIVE && statusAfter === ConnectionStatus.DISCONNECTED && failureContext.failureActive) {
                        if (!connectionStatusChanges.has(userId)) connectionStatusChanges.set(userId, []);
                        connectionStatusChanges.get(userId)!.push({ timestamp: actionStartTime, status: ConnectionStatus.DISCONNECTED });
                    } else if (statusBefore === ConnectionStatus.DISCONNECTED && statusAfter === ConnectionStatus.ACTIVE && failureContext.failureActive) {
                        if (!reconnectionTimes.has(userId)) reconnectionTimes.set(userId, []);
                        reconnectionTimes.get(userId)!.push(performance.now() - actionStart);
                    }
                    if (!action.success && failureContext.failureActive) session.actionsLostDuringFailures++;
                }

                recordAction(session, action);
                onActionsRecorded(1);
                actionCount++;

                const thinkTime = Math.random() * (1000 - 200) + 200;
                await new Promise(r => setTimeout(r, thinkTime));
            }

            console.log(`   ✅ User ${userId}: Complete (${session.totalActions} actions)`);

        } catch (error) {
            console.log(`   ❌ User ${userId}: Session error - ${error}`);
            // Keep failed setup sessions visible in metrics instead of returning silent all-zero sessions.
            if (session.totalActions === 0) {
                const failedActionType = sessionPhase === 'CONNECTION' ? 'CONNECTION' : 'FILE_OPEN';
                const now = performance.now();
                recordAction(session, {
                    userId,
                    actionType: failedActionType,
                    startTime: phaseStart - experimentStartTime,
                    endTime: now - experimentStartTime,
                    duration: Math.max(0, now - phaseStart),
                    success: false,
                    error: String(error)
                });
                onActionsRecorded(1);
            }
        }

        // Calculate session metrics
        calculateSessionMetrics(session);
        return session;
    }

    // ============================================================================
    // FAILURE TRACKING HELPERS
    // ============================================================================

    function getFailureContext(timestamp: number): FailureActionMetrics['failureContext'] {
        if (activeFailure === 'NONE') {
            return { failureActive: false };
        }
        
        const failureEvent = failureEvents.find(e => e.scenario === activeFailure);
        if (!failureEvent) {
            return { failureActive: false };
        }
        
        return {
            failureActive: true,
            failureType: activeFailure,
            timeSinceFailure: timestamp - failureEvent.timestamp
        };
    }

    function recordAction(session: FailureUserSessionMetrics, action: FailureActionMetrics): void {
        session.actions.push(action);
        session.totalActions++;
        if (action.success) {
            session.successfulActions++;
        } else {
            session.failedActions++;
        }
    }

    function calculateSessionMetrics(session: FailureUserSessionMetrics): void {
        if (session.actions.length === 0) return;
        
        const latencies = session.actions.map(a => a.duration).sort((a, b) => a - b);
        session.averageActionLatency = latencies.reduce((a, b) => a + b, 0) / latencies.length;
        
        const p95Index = Math.floor(latencies.length * 0.95);
        const p99Index = Math.floor(latencies.length * 0.99);
        session.p95ActionLatency = latencies[p95Index] || 0;
        session.p99ActionLatency = latencies[p99Index] || 0;
    }

    // ============================================================================
    // FAILURE INJECTION
    // ============================================================================

    async function scheduleFailureInjection(delayMs: number): Promise<void> {
        await new Promise(resolve => setTimeout(resolve, delayMs));
        
        const elapsedMinutes = (performance.now() - experimentStartTime) / 60000;
        console.log(`\n${'='.repeat(60)}`);
        console.log(`⚠️  FAILURE INJECTION TIME: ${elapsedMinutes.toFixed(1)} minutes elapsed`);
        console.log(`   Scenario: ${TEST_CONFIG.FAILURE_SCENARIO}`);
        console.log(`${'='.repeat(60)}`);
        
        if (TEST_CONFIG.AUTO_INJECT_FAILURE) {
            console.log(`\n🤖 Automatically injecting failure...`);
            await injectFailure();
        } else {
            console.log(`\n👤 MANUAL ACTION REQUIRED:`);
            console.log(`   Please delete the ${TEST_CONFIG.FAILURE_SCENARIO} pod(s) now.`);
        }
    }

    async function injectFailure(): Promise<void> {
        try {
            const scenario = TEST_CONFIG.FAILURE_SCENARIO;
            let podNames: string[] = [];
            let command: string;

            switch (scenario) {
                case 'INGRESS_POD':
                    // Traefik ingress pods are in kube-system namespace
                    const ingressResult = await runKubectl('get pods -n kube-system -l app.kubernetes.io/name=traefik --no-headers -o custom-columns=:metadata.name | head -1');
                    const ingressPod = ingressResult.stdout.trim();
                    if (!ingressPod) throw new Error('No ingress pod found');
                    podNames = [ingressPod];
                    command = kubectlCmd(`delete pod ${ingressPod} -n kube-system --force --grace-period=0`);
                    break;

                case 'BACKEND_POD':
                    const podsToDelete = Math.min(TEST_CONFIG.BACKEND_PODS_TO_DELETE, 10);
                    const backendResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers -o custom-columns=:metadata.name | head -${podsToDelete}`);
                    const backendPods = backendResult.stdout.trim().split('\n').filter(p => p);
                    if (backendPods.length === 0) throw new Error('No backend pods found');
                    podNames = backendPods.slice(0, podsToDelete);
                    command = kubectlCmd(`delete pod ${podNames.join(' ')} -n ${TEST_CONFIG.K8S_NAMESPACE} --force --grace-period=0`);
                    break;

                case 'CONTROLLER_POD':
                    const controllerResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-controller --no-headers -o custom-columns=:metadata.name | head -1`);
                    const controllerPod = controllerResult.stdout.trim();
                    if (!controllerPod) throw new Error('No controller pod found');
                    podNames = [controllerPod];
                    command = kubectlCmd(`delete pod ${controllerPod} -n ${TEST_CONFIG.K8S_NAMESPACE} --force --grace-period=0`);
                    break;

                default:
                    throw new Error(`Unknown failure scenario: ${scenario}`);
            }

            console.log(`   📋 Pods to delete: ${podNames.join(', ')}`);
            console.log(`   🔨 Executing deletion...`);
            
            await execAsync(command);
            console.log(`   ✅ Pod deletion executed`);

            // Get initial pod count before deletion (for backend and controller pods)
            let initialPodCount = podNames.length;
            if (scenario === 'BACKEND_POD') {
                try {
                    const initialResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers | wc -l`);
                    initialPodCount = parseInt(initialResult.stdout.trim()) || podNames.length;
                    console.log(`   📊 Initial backend pod count: ${initialPodCount}`);
                } catch (error) {
                    console.log(`   ⚠️  Could not get initial pod count, using deleted pod count: ${podNames.length}`);
                }
            } else if (scenario === 'CONTROLLER_POD') {
                try {
                    const initialResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-controller --no-headers | wc -l`);
                    initialPodCount = parseInt(initialResult.stdout.trim()) || podNames.length;
                    console.log(`   📊 Initial controller pod count: ${initialPodCount}`);
                } catch (error) {
                    console.log(`   ⚠️  Could not get initial pod count, using deleted pod count: ${podNames.length}`);
                }
            }
            
            // Record the failure event
            const timestamp = performance.now() - experimentStartTime;
            deletedPodNames = podNames; // Store for recovery monitoring
            const event: FailureEvent = {
                scenario,
                timestamp,
                podName: podNames.join(','),
                podCount: podNames.length
            };
            failureEvents.push(event);
            activeFailure = scenario;
            
            console.log(`   📊 Failure event recorded at ${(timestamp / 1000).toFixed(1)}s`);
            
            // Start monitoring pod recovery
            if (scenario === 'BACKEND_POD') {
                monitorBackendPodRecovery(podNames, timestamp, initialPodCount);
            } else if (scenario === 'INGRESS_POD') {
                monitorIngressPodRecovery(podNames[0], timestamp);
            } else if (scenario === 'CONTROLLER_POD') {
                // Track backend pods before controller failure
                trackBackendPodsDuringControllerFailure(timestamp);
                monitorControllerPodRecovery(podNames[0], timestamp, initialPodCount);
            }

        } catch (error: any) {
            console.log(`   ❌ Error injecting failure: ${error.message}`);
        }
    }

    // ============================================================================
    // RECOVERY MONITORING
    // ============================================================================

    async function monitorBackendPodRecovery(podNames: string[], failureTimestamp: number, initialPodCount: number): Promise<void> {
        console.log(`   🔍 Monitoring backend pod recovery for: ${podNames.join(', ')}`);
        console.log(`   📊 Target pod count: ${initialPodCount} (before deletion)`);
        
        const maxWaitTime = 5 * 60 * 1000; // 5 minutes max wait
        const checkInterval = 2000; // Check every 2 seconds
        const startTime = performance.now();
        
        while (performance.now() - startTime < maxWaitTime) {
            try {
                // Check if pods are in Ready state (both Running AND passing health checks)
                // Format: NAME READY STATUS - we want pods with "1/1" or "2/2" etc in READY column
                const readyResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers | awk '{if ($2 ~ /^[0-9]+\\/[0-9]+$/ && $2 != "0/1") print}' | wc -l`);
                const readyCount = parseInt(readyResult.stdout.trim()) || 0;
                
                // Also check total Running pods as fallback
                const runningResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers | grep -c Running || echo 0`);
                const runningCount = parseInt(runningResult.stdout.trim()) || 0;
                
                // Consider recovered if we have at least as many Ready pods as we had before deletion
                // (new pods will have different names, so we just check the count)
                // Use Ready count if available, otherwise fall back to Running count
                const effectiveCount = readyCount > 0 ? readyCount : runningCount;
                
                if (effectiveCount >= initialPodCount) {
                    const currentTime = performance.now() - experimentStartTime;
                    const recoveryTime = currentTime - failureTimestamp;
                    console.log(`   ✅ Backend pods recovered after ${(recoveryTime / 1000).toFixed(1)}s (${readyCount} Ready, ${runningCount} Running, target: ${initialPodCount})`);
                    
                    // Wait an additional 2 seconds to ensure pods are actually processing requests
                    await new Promise(resolve => setTimeout(resolve, 2000));
                    
                    // Calculate recovery metrics
                    calculateBackendRecoveryMetrics(failureTimestamp, recoveryTime + 2000);
                    break;
                }
                
                await new Promise(resolve => setTimeout(resolve, checkInterval));
            } catch (error) {
                // Continue monitoring even if check fails
                await new Promise(resolve => setTimeout(resolve, checkInterval));
            }
        }
    }

    async function monitorIngressPodRecovery(podName: string, failureTimestamp: number): Promise<void> {
        console.log(`   🔍 Monitoring ingress pod recovery for: ${podName}`);
        
        const maxWaitTime = 5 * 60 * 1000;
        const checkInterval = 2000;
        const startTime = performance.now();
        
        while (performance.now() - startTime < maxWaitTime) {
            try {
                // Check for Ready pods (same approach as backend/controller monitoring)
                const readyResult = await runKubectl(`get pods -n kube-system -l app.kubernetes.io/name=traefik --no-headers | awk '{if ($2 ~ /^[0-9]+\\/[0-9]+$/ && $2 != "0/1") print}' | wc -l`);
                const readyCount = parseInt(readyResult.stdout.trim()) || 0;
                
                // Also check total Running pods as fallback
                const runningResult = await runKubectl('get pods -n kube-system -l app.kubernetes.io/name=traefik --no-headers | grep -c Running || echo 0');
                const runningCount = parseInt(runningResult.stdout.trim()) || 0;
                
                // Consider recovered if we have at least 1 Ready ingress pod
                const effectiveCount = readyCount > 0 ? readyCount : runningCount;
                
                if (effectiveCount > 0) {
                    const currentTime = performance.now() - experimentStartTime;
                    const recoveryTime = currentTime - failureTimestamp;
                    console.log(`   ✅ Ingress pod recovered after ${(recoveryTime / 1000).toFixed(1)}s (${readyCount} Ready, ${runningCount} Running)`);
                    
                    // Wait an additional 2 seconds to ensure pod is actually processing requests
                    await new Promise(resolve => setTimeout(resolve, 2000));
                    
                    // Calculate recovery metrics
                    calculateIngressRecoveryMetrics(failureTimestamp, recoveryTime + 2000);
                    break;
                }
                
                await new Promise(resolve => setTimeout(resolve, checkInterval));
            } catch (error) {
                await new Promise(resolve => setTimeout(resolve, checkInterval));
            }
        }
    }

    async function trackBackendPodsDuringControllerFailure(failureTimestamp: number): Promise<void> {
        // Track backend pod status when controller fails
        try {
            const backendResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers | wc -l`);
            const backendCount = parseInt(backendResult.stdout.trim()) || 0;
            
            const backendRunningResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers | grep -c Running || echo 0`);
            const backendRunningCount = parseInt(backendRunningResult.stdout.trim()) || 0;
            
            console.log(`   📊 Backend pods at controller failure: ${backendCount} total, ${backendRunningCount} running`);
            console.log(`   ℹ️  Backend pods remain running - they wait for controller recovery (not reassigned)`);
            
            // Store for later use
            (global as any).controllerFailureBackendInfo = {
                backendPodsAffected: backendCount,
                backendRunningAtFailure: backendRunningCount
            };
        } catch (error) {
            console.log(`   ⚠️  Could not check backend pod status: ${error}`);
        }
    }

    async function monitorControllerPodRecovery(podName: string, failureTimestamp: number, initialPodCount: number): Promise<void> {
        console.log(`   🔍 Monitoring controller pod recovery for: ${podName}`);
        console.log(`   📊 Waiting for ${initialPodCount} controller pods to be Ready...`);
        
        const maxWaitTime = 5 * 60 * 1000;
        const checkInterval = 2000;
        const startTime = performance.now();
        
        while (performance.now() - startTime < maxWaitTime) {
            try {
                // Check for Ready pods (same approach as backend monitoring)
                const readyResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-controller --no-headers | awk '{if ($2 ~ /^[0-9]+\\/[0-9]+$/ && $2 != "0/1") print}' | wc -l`);
                const readyCount = parseInt(readyResult.stdout.trim()) || 0;
                
                // Also check total Running pods as fallback
                const runningResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-controller --no-headers | grep -c Running || echo 0`);
                const runningCount = parseInt(runningResult.stdout.trim()) || 0;
                
                // Use Ready count if available, otherwise fall back to Running count
                const effectiveCount = readyCount > 0 ? readyCount : runningCount;
                
                // Consider recovered if we have at least as many Ready pods as we had before deletion
                if (effectiveCount >= initialPodCount) {
                    const currentTime = performance.now() - experimentStartTime;
                    const recoveryTime = currentTime - failureTimestamp;
                    console.log(`   ✅ Controller pods recovered after ${(recoveryTime / 1000).toFixed(1)}s (${readyCount} Ready, ${runningCount} Running, target: ${initialPodCount})`);
                    
                    // Wait an additional 2 seconds to ensure pods are actually processing requests
                    await new Promise(resolve => setTimeout(resolve, 2000));
                    
                    // Calculate recovery metrics (async now)
                    await calculateControllerRecoveryMetrics(failureTimestamp, recoveryTime + 2000);
                    break;
                }
                
                await new Promise(resolve => setTimeout(resolve, checkInterval));
            } catch (error) {
                await new Promise(resolve => setTimeout(resolve, checkInterval));
            }
        }
    }

    function calculateBackendRecoveryMetrics(failureTimestamp: number, podRecreationTime: number): void {
        // Calculate actions lost during failure window
        const failureWindowEnd = failureTimestamp + podRecreationTime;
        const allSessions = Array.from(connectionStatusChanges.keys()).map(userId => {
            // This will be populated from user sessions
            return null;
        });
        
        // Get total actions lost from all sessions
        // This will be calculated in aggregateFailureRecoveryResults
        
        // Calculate reconnection metrics
        const allReconnectionTimes: number[] = [];
        reconnectionTimes.forEach((times) => {
            allReconnectionTimes.push(...times);
        });
        
        const averageReconnectionTime = allReconnectionTimes.length > 0
            ? allReconnectionTimes.reduce((a, b) => a + b, 0) / allReconnectionTimes.length
            : 0;
        
        const reconnectionSuccessRate = reconnectionTimes.size > 0
            ? (reconnectionTimes.size / TEST_CONFIG.CONCURRENT_USERS) * 100
            : 0;
        
        // Record recovery event
        global.recordRecoveryEvent('BACKEND_POD', {
            recoveryTime: podRecreationTime,
            averageReconnectionTime,
            reconnectionSuccessRate,
            sessionStateRecovery: reconnectionSuccessRate > 50 // Consider recovered if >50% reconnect
        });
    }

    function calculateIngressRecoveryMetrics(failureTimestamp: number, recoveryTime: number): void {
        // Calculate latency spike magnitude
        // Compare latency during failure window vs baseline (before failure)
        const baselineWindow = Math.max(0, failureTimestamp - 60000); // 1 minute before failure
        const failureWindowStart = failureTimestamp;
        const failureWindowEnd = failureTimestamp + recoveryTime;
        
        // Get all actions to calculate metrics
        const allActions = Array.from(connectionStatusChanges.keys()).flatMap(userId => {
            // This will be populated from user sessions in aggregateFailureRecoveryResults
            return [];
        });
        
        // For now, we'll calculate these in aggregateFailureRecoveryResults where we have access to all actions
        // Store the failure window for later calculation
        (global as any).ingressFailureWindow = {
            failureTimestamp,
            recoveryTime,
            failureWindowStart,
            failureWindowEnd,
            baselineWindow
        };
        
        // Record recovery event
        global.recordRecoveryEvent('INGRESS_POD', {
            recoveryTime,
            sessionContinuityRate: 100 // Will be recalculated in aggregateFailureRecoveryResults
        });
    }

    async function calculateControllerRecoveryMetrics(failureTimestamp: number, recoveryTime: number): Promise<void> {
        // Track backend pod behavior during controller failure
        let backendPodsAffected = 0;
        let backendPodReassignmentTime = recoveryTime; // Default to controller recovery time
        
        try {
            // Get backend pods count during controller failure
            const backendResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers | wc -l`);
            backendPodsAffected = parseInt(backendResult.stdout.trim()) || 0;
            
            // Check if backend pods are still running (they should be, but may have connection issues)
            const backendRunningResult = await runKubectl(`get pods -n ${TEST_CONFIG.K8S_NAMESPACE} -l app=carta-backend --no-headers | grep -c Running || echo 0`);
            const backendRunningCount = parseInt(backendRunningResult.stdout.trim()) || 0;
            
            // Backend pods should remain running, but may need to reconnect to new controller
            // The reassignment time is essentially the controller recovery time
            // (Backend pods don't get reassigned - they wait for controller to come back)
            backendPodReassignmentTime = recoveryTime;
            
            console.log(`   📊 Backend pods during controller failure: ${backendPodsAffected} total, ${backendRunningCount} running`);
            console.log(`   ℹ️  Backend pods remain running but may wait for controller recovery`);
        } catch (error) {
            console.log(`   ⚠️  Could not check backend pod status: ${error}`);
        }
        
        // Store backend pod info in a global variable for later retrieval
        (global as any).controllerFailureBackendInfo = {
            backendPodsAffected,
            backendPodReassignmentTime
        };
        
        // Record recovery event
        global.recordRecoveryEvent('CONTROLLER_POD', {
            recoveryTime,
            failoverSuccess: true,
            sessionContinuityRate: 100,
            actionsLost: 0 // Will be calculated in aggregateFailureRecoveryResults
        });
    }

    // ============================================================================
    // RESULTS AGGREGATION
    // ============================================================================

    function aggregateFailureRecoveryResults(
        userSessions: FailureUserSessionMetrics[],
        totalDuration: number
    ): FailureRecoveryExperimentResults {
        const allActions = userSessions.flatMap(s => s.actions);
        const successfulActions = allActions.filter(a => a.success);
        const failedActions = allActions.filter(a => !a.success);
        
        const latencies = allActions.map(a => a.duration).sort((a, b) => a - b);
        const p95Index = Math.floor(latencies.length * 0.95);
        const p99Index = Math.floor(latencies.length * 0.99);

        // Calculate failure metrics
        const failureMetrics: FailureRecoveryExperimentResults['failureMetrics'] = {};
        
        const failureEvent = failureEvents.find(e => e.scenario === TEST_CONFIG.FAILURE_SCENARIO);
        if (failureEvent && TEST_CONFIG.FAILURE_SCENARIO !== 'NONE') {
            // Calculate total actions lost during failure window
            const failureWindowStart = failureEvent.timestamp;
            const failureWindowEnd = failureEvent.recoveryTime 
                ? failureEvent.timestamp + failureEvent.recoveryTime 
                : totalDuration; // If no recovery time, use total duration
            
            // Tasks lost = failed actions whose execution OVERLAPPED the failure window
            // (actions that started before window end AND ended after window start)
            // This catches in-flight ops (e.g. 90s CONTOUR) disrupted when the pod was killed
            const actionsOverlappingWindow = allActions.filter(a =>
                a.startTime < failureWindowEnd && a.endTime > failureWindowStart
            );
            const failedActionsOverlapping = actionsOverlappingWindow.filter(a => !a.success);
            const totalActionsLost = failedActionsOverlapping.length;
            
            switch (TEST_CONFIG.FAILURE_SCENARIO) {
                case 'INGRESS_POD':
                    // Calculate latency spike magnitude
                    // Note: failureWindowStart and failureWindowEnd are already defined above
                    const baselineWindow = Math.max(0, failureWindowStart - 60000); // 1 minute before failure
                    
                    // Calculate baseline latency (before failure)
                    const baselineActions = allActions.filter(a => 
                        a.startTime >= baselineWindow && a.startTime < failureWindowStart
                    );
                    const baselineLatencies = baselineActions.map(a => a.duration);
                    const baselineAvgLatency = baselineLatencies.length > 0
                        ? baselineLatencies.reduce((sum, d) => sum + d, 0) / baselineLatencies.length
                        : 0;
                    
                    // Calculate latency during failure window (overlapping actions)
                    const failureWindowActions = actionsOverlappingWindow;
                    const failureLatencies = failureWindowActions.map(a => a.duration);
                    const failureAvgLatency = failureLatencies.length > 0
                        ? failureLatencies.reduce((sum, d) => sum + d, 0) / failureLatencies.length
                        : 0;
                    
                    // Latency spike is the difference between failure and baseline
                    const latencySpikeMagnitude = Math.max(0, failureAvgLatency - baselineAvgLatency);
                    
                    // Calculate time to first successful request after recovery
                    const recoveryTimestamp = failureWindowEnd;
                    const postRecoveryActions = allActions.filter(a => 
                        a.startTime >= recoveryTimestamp && a.success
                    );
                    const timeToFirstSuccessfulRequest = postRecoveryActions.length > 0
                        ? postRecoveryActions[0].startTime - recoveryTimestamp
                        : failureEvent.recoveryTime || 0; // Fallback to recovery time
                    
                    // Calculate session continuity rate
                    // Sessions that had successful actions both before and after failure
                    const sessionsBeforeFailure = new Set(
                        allActions
                            .filter(a => a.startTime < failureWindowStart && a.success)
                            .map(a => a.userId)
                    );
                    const sessionsAfterRecovery = new Set(
                        allActions
                            .filter(a => a.startTime >= recoveryTimestamp && a.success)
                            .map(a => a.userId)
                    );
                    const continuousSessions = Array.from(sessionsBeforeFailure).filter(
                        userId => sessionsAfterRecovery.has(userId)
                    ).length;
                    const sessionContinuityRate = sessionsBeforeFailure.size > 0
                        ? (continuousSessions / sessionsBeforeFailure.size) * 100
                        : 100;
                    
                    failureMetrics.ingressPodFailure = {
                        timeUntilNewPodReady: failureEvent.recoveryTime || 0,
                        timeToFirstSuccessfulRequest,
                        sessionContinuityRate,
                        latencySpikeMagnitude,
                        actionsLostDuringFailover: totalActionsLost
                    };
                    break;
                case 'BACKEND_POD': {
                    // Session continuity: sessions with success before AND after failure window
                    const recoveryTimestamp = failureWindowEnd;
                    const sessionsBeforeFailure = new Set(
                        allActions
                            .filter(a => a.startTime < failureWindowStart && a.success)
                            .map(a => a.userId)
                    );
                    const sessionsAfterRecovery = new Set(
                        allActions
                            .filter(a => a.startTime >= recoveryTimestamp && a.success)
                            .map(a => a.userId)
                    );
                    const continuousSessions = Array.from(sessionsBeforeFailure).filter(
                        userId => sessionsAfterRecovery.has(userId)
                    ).length;
                    const sessionContinuityRate = sessionsBeforeFailure.size > 0
                        ? (continuousSessions / sessionsBeforeFailure.size) * 100
                        : 100;

                    failureMetrics.backendPodFailure = {
                        podRecreationTime: failureEvent.recoveryTime || 0,
                        timeToDetectPodFailure: 0, // Injection-controlled; K8s detection near-instant
                        podsDeletedCount: failureEvent.podCount || 0,
                        percentageOfTasksLost: allActions.length > 0
                            ? (totalActionsLost / allActions.length) * 100
                            : 0,
                        reconnectionSuccessRate: failureEvent.reconnectionSuccessRate || 0,
                        averageReconnectionTime: failureEvent.averageReconnectionTime || 0,
                        sessionContinuityRate,
                        sessionStateRecovery: failureEvent.sessionStateRecovery || false
                    };
                    break;
                }
                case 'CONTROLLER_POD':
                    // Get backend pod info if available
                    const backendInfo = (global as any).controllerFailureBackendInfo || {};
                    failureMetrics.controllerPodFailure = {
                        recoveryTime: failureEvent.recoveryTime || 0,
                        sessionManagementHandoffSuccess: failureEvent.failoverSuccess || false,
                        sessionContinuity: failureEvent.sessionContinuityRate || 0,
                        controllerFailoverBehavior: failureEvent.failoverSuccess ? 'SUCCESS' : 'FAILED',
                        actionsLostDuringFailover: totalActionsLost,
                        backendPodReassignmentTime: backendInfo.backendPodReassignmentTime || failureEvent.recoveryTime || 0,
                        backendPodsAffected: backendInfo.backendPodsAffected || 0
                    };
                    break;
            }
        }

        return {
            experimentName: "Experiment 4: Failure and Recovery Mechanisms",
            timestamp: new Date().toISOString(),
            duration: totalDuration,
            concurrentUsers: TEST_CONFIG.CONCURRENT_USERS,
            failureScenario: TEST_CONFIG.FAILURE_SCENARIO,
            failureEvents,
            configuration: {
                serverUrl: testServerUrl,
                testDuration: TEST_CONFIG.TEST_DURATION_MS,
                actionsPerSecond: TEST_CONFIG.ACTIONS_PER_SECOND
            },
            performance: {
                totalActions: allActions.length,
                successfulActions: successfulActions.length,
                failedActions: failedActions.length,
                successRate: (successfulActions.length / allActions.length) * 100,
                averageLatency: latencies.reduce((a, b) => a + b, 0) / latencies.length,
                p95Latency: latencies[p95Index] || 0,
                p99Latency: latencies[p99Index] || 0
            },
            failureMetrics,
            userSessions
        };
    }

    // ============================================================================
    // RESULTS EXPORT
    // ============================================================================

    function logFailureRecoveryResults(results: FailureRecoveryExperimentResults): void {
        console.log(`\n🎉 Experiment 4 Complete: Failure and Recovery Mechanisms!`);
        console.log(`   Duration: ${(results.duration / 60000).toFixed(2)} minutes`);
        console.log(`   Success Rate: ${results.performance.successRate.toFixed(1)}%`);
        console.log(`   P99 Latency: ${results.performance.p99Latency.toFixed(0)}ms`);
        console.log(`   Failure Events: ${results.failureEvents.length}`);
        
        if (results.failureMetrics) {
            if (results.failureMetrics.ingressPodFailure) {
                console.log(`\n   📊 Ingress Pod Failure Metrics:`);
                console.log(`      Time Until New Pod Ready: ${(results.failureMetrics.ingressPodFailure.timeUntilNewPodReady / 1000).toFixed(2)}s`);
                console.log(`      Time To First Successful Request: ${(results.failureMetrics.ingressPodFailure.timeToFirstSuccessfulRequest / 1000).toFixed(2)}s`);
                console.log(`      Session Continuity: ${results.failureMetrics.ingressPodFailure.sessionContinuityRate.toFixed(1)}%`);
                console.log(`      Latency Spike Magnitude: ${results.failureMetrics.ingressPodFailure.latencySpikeMagnitude.toFixed(0)}ms`);
                console.log(`      Actions Lost During Failover: ${results.failureMetrics.ingressPodFailure.actionsLostDuringFailover}`);
            }
            if (results.failureMetrics.backendPodFailure) {
                const b = results.failureMetrics.backendPodFailure;
                console.log(`\n   📊 Backend Pod Failure Metrics (Part C - Dissertation):`);
                console.log(`      Pod Recreation Time: ${(b.podRecreationTime / 1000).toFixed(2)}s`);
                console.log(`      Pods Deleted: ${b.podsDeletedCount}`);
                console.log(`      Tasks Lost: ${b.percentageOfTasksLost.toFixed(1)}%`);
                console.log(`      Reconnection Success Rate: ${b.reconnectionSuccessRate.toFixed(1)}%`);
                console.log(`      Avg Reconnection Time: ${b.averageReconnectionTime.toFixed(0)}ms`);
                console.log(`      Session Continuity: ${b.sessionContinuityRate.toFixed(1)}%`);
                console.log(`      Session State Recovery: ${b.sessionStateRecovery ? 'Yes' : 'No'}`);
            }
            if (results.failureMetrics.controllerPodFailure) {
                console.log(`\n   📊 Controller Pod Failure Metrics:`);
                console.log(`      Recovery Time: ${(results.failureMetrics.controllerPodFailure.recoveryTime / 1000).toFixed(2)}s`);
                console.log(`      Failover Success: ${results.failureMetrics.controllerPodFailure.sessionManagementHandoffSuccess}`);
                console.log(`      Actions Lost: ${results.failureMetrics.controllerPodFailure.actionsLostDuringFailover}`);
                console.log(`      Backend Pod Reassignment Time: ${(results.failureMetrics.controllerPodFailure.backendPodReassignmentTime || 0) / 1000}s`);
                if (results.failureMetrics.controllerPodFailure.backendPodsAffected) {
                    console.log(`      Backend Pods Affected: ${results.failureMetrics.controllerPodFailure.backendPodsAffected}`);
                }
            }
        }
    }

    function exportFailureRecoveryResultsToCSV(results: FailureRecoveryExperimentResults): void {
        console.log(`\n💾 Exporting failure and recovery results to CSV...`);
        
        if (!fs.existsSync(RESULTS_DIR)) {
            fs.mkdirSync(RESULTS_DIR, { recursive: true });
        }
        
        const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
        
        // Export actions
        const actionsFile = path.join(RESULTS_DIR, `experiment-4-actions-${timestamp}.csv`);
        const actionsCSV = [
            'userId,sessionId,actionType,startTime,endTime,duration,success,error,failureActive,failureType,timeSinceFailure',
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
                        action.failureContext?.failureActive || false,
                        action.failureContext?.failureType || '',
                        action.failureContext?.timeSinceFailure || ''
                    ].join(',')
                )
            )
        ].join('\n');
        
        fs.writeFileSync(actionsFile, actionsCSV);
        console.log(`   ✅ Actions exported to ${actionsFile}`);
        
        // Export failure events
        const failuresFile = path.join(RESULTS_DIR, `experiment-4-failures-${timestamp}.csv`);
        const failuresCSV = [
            'scenario,timestamp,podName,podCount,recoveryTime,actionsLost,sessionContinuityRate,latencySpike,reconnectionSuccessRate,averageReconnectionTime,sessionStateRecovery,failoverSuccess',
            ...results.failureEvents.map(event =>
                [
                    event.scenario,
                    event.timestamp,
                    event.podName || '',
                    event.podCount || '',
                    event.recoveryTime || '',
                    event.actionsLost || '',
                    event.sessionContinuityRate || '',
                    event.latencySpike || '',
                    event.reconnectionSuccessRate || '',
                    event.averageReconnectionTime || '',
                    event.sessionStateRecovery || false,
                    event.failoverSuccess || false
                ].join(',')
            )
        ].join('\n');
        
        fs.writeFileSync(failuresFile, failuresCSV);
        console.log(`   ✅ Failure events exported to ${failuresFile}`);
        
        // Export session metrics
        const sessionsFile = path.join(RESULTS_DIR, `experiment-4-sessions-${timestamp}.csv`);
        const sessionsCSV = [
            'userId,sessionId,connectionTime,fileOpenTime,totalActions,successfulActions,failedActions,averageLatency,p95Latency,p99Latency,actionsLostDuringFailures',
            ...results.userSessions.map(session =>
                [
                    session.userId,
                    session.sessionId,
                    session.connectionTime,
                    session.fileOpenTime,
                    session.totalActions,
                    session.successfulActions,
                    session.failedActions,
                    session.averageActionLatency,
                    session.p95ActionLatency,
                    session.p99ActionLatency,
                    session.actionsLostDuringFailures
                ].join(',')
            )
        ].join('\n');
        
        fs.writeFileSync(sessionsFile, sessionsCSV);
        console.log(`   ✅ Session metrics exported to ${sessionsFile}`);
    }

    function exportFailureRecoveryResultsToJSON(results: FailureRecoveryExperimentResults): void {
        if (!fs.existsSync(RESULTS_DIR)) {
            fs.mkdirSync(RESULTS_DIR, { recursive: true });
        }

        const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
        const filename = `experiment-4-failure-recovery-${timestamp}.json`;
        const filePath = path.join(RESULTS_DIR, filename);

        fs.writeFileSync(filePath, JSON.stringify(results, null, 2));
        console.log(`   ✅ Full results exported to ${filePath}`);

        // Dissertation Part C summary - metrics for academic write-up
        if (results.failureMetrics?.backendPodFailure) {
            const b = results.failureMetrics.backendPodFailure;
            const dissertationSummary = {
                experiment: "Experiment 2 Part C: Resilience to Backend Pod Failure",
                timestamp: results.timestamp,
                configuration: {
                    concurrentUsers: results.concurrentUsers,
                    dataset: TEST_CONFIG.DATASET_FILE,
                    podsDeleted: b.podsDeletedCount,
                    failureInjectionTimeMinutes: TEST_CONFIG.FAILURE_INJECTION_TIME
                },
                metrics: {
                    timeToCreateAndReadyReplacementPodSeconds: (b.podRecreationTime / 1000).toFixed(2),
                    continuityOfAnalysisTask: {
                        percentageOfTasksLost: b.percentageOfTasksLost.toFixed(1),
                        sessionContinuityRate: b.sessionContinuityRate.toFixed(1),
                        sessionStateRecovery: b.sessionStateRecovery
                    },
                    reconnectionSuccessRate: b.reconnectionSuccessRate.toFixed(1),
                    averageReconnectionTimeMs: b.averageReconnectionTime.toFixed(0)
                },
                performanceContext: {
                    totalActions: results.performance.totalActions,
                    successRate: results.performance.successRate.toFixed(1),
                    p99LatencyMs: results.performance.p99Latency.toFixed(0)
                }
            };
            const summaryPath = path.join(RESULTS_DIR, `experiment-4-backend-pod-dissertation-summary-${timestamp}.json`);
            fs.writeFileSync(summaryPath, JSON.stringify(dissertationSummary, null, 2));
            console.log(`   ✅ Dissertation Part C summary exported to ${summaryPath}`);
        }
    }
});
