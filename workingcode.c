/*
 * Spacecraft Orbital Mission Communication System - FINAL FIXED ARCHITECTURE
 * --------------------------------------------------------------------------
 * Like-for-like comparison against the Week 14 stress test (ISSUE_MODE 1):
 * Keeps the exact same 13.3 msg/s Ascent stress load AND the exact same
 * 150 ms (6.7 msg/s) downlink Logger processing time, while resolving all
 * architectural bottlenecks honestly:
 *
 *   1. Dedicated Safety Path: Emergency alerts use xEmergencyQueue (size 5)
 *      served by a dedicated vEmergencyHandlerTask (Idle + 4), bypassing the
 *      150 ms telemetry downlink so alerts meet their 50 ms deadline.
 *      vEmergencyTask still sends with portMAX_DELAY (honest block tracking).
 *   2. Priority-Ordered Downlink via Task Notifications (no Queue Set bugs):
 *      vLoggerTask wakes via ulTaskNotifyTake() and always drains
 *      xCommandQueue (size 5) before xTelemetryQueue (1-slot overwrite
 *      mailbox), keeping the unchanged 150 ms processing time for both.
 *   3. Exact Conservation & Explicit NACKs: Every generated message is
 *      accounted for (Gen == Proc + Drop + Overw + Flsh). Perishable
 *      old-phase telemetry is flushed on phase change; obsolete pending
 *      ground commands are explicitly NACKed and reported—never silently lost.
 *   4. Deadlock-Free Cooperative Shutdown: Replaces vTaskSuspend() with stop
 *      flags + notification wake-ups so no task is frozen holding a mutex.
 */

/* Standard includes. */
#include <stdio.h>
#include <stdlib.h>
#include <stdarg.h>
#include <string.h>

/* FreeRTOS kernel includes. */
#include "FreeRTOS.h"
#include "task.h"
#include "queue.h"
#include "semphr.h"

/*-----------------------------------------------------------*/
/* 0. EXPERIMENT CONFIGURATION                               */
/*-----------------------------------------------------------*/
#ifndef ISSUE_MODE
#define ISSUE_MODE               1      /* 0 = normal, 1 = stress (13.3 msg/s) */
#endif

#define EMG_QUEUE_LENGTH         5
#define CMD_QUEUE_LENGTH         5
#define TLM_QUEUE_LENGTH         1      /* 1-slot latest-value mailbox         */

#define LOGGER_PROCESS_MS        150    /* Unchanged from Week 14 (6.7 msg/s)  */

/* Producer periods (ms) - identical to Week 14 stress test */
#define TLM_PERIOD_PRE_MS        1500
#define TLM_PERIOD_LAUNCH_MS     250
#define TLM_PERIOD_ORBIT_MS      1000
#define CMD_PERIOD_ORBIT_MS      600
#define CMD_IDLE_MS              500
#define EMG_PERIOD_MS            4500

#if (ISSUE_MODE == 0)
#define TLM_PERIOD_ASCENT_MS     250    /* NORMAL: 4.0 msg/s telemetry         */
#define CMD_PERIOD_ASCENT_MS     600    /* NORMAL: 1.7 msg/s ground commands   */
#else
#define TLM_PERIOD_ASCENT_MS     100    /* STRESS: 10.0 msg/s telemetry        */
#define CMD_PERIOD_ASCENT_MS     300    /* STRESS:  3.3 msg/s ground commands  */
#endif

/* Real-time latency deadlines (ms) - identical to Week 14 */
#define DEADLINE_TLM_MS          500
#define DEADLINE_CMD_MS          400
#define DEADLINE_EMG_MS          50

/*-----------------------------------------------------------*/
/* 1. MISSION PHASES & MESSAGE DEFINITIONS                   */
/*-----------------------------------------------------------*/
typedef enum {
    PHASE_PRE_MISSION = 0,
    PHASE_LAUNCH,
    PHASE_ASCENT,
    PHASE_ORBIT_INSERTION,
    PHASE_COUNT
} MissionPhase_t;

typedef enum {
    MSG_TELEMETRY = 0,
    MSG_GROUND_CMD,
    MSG_EMERGENCY,
    MSG_TYPE_COUNT
} MessageType_t;

typedef struct {
    MessageType_t eType;
    MissionPhase_t ePhase;
    uint32_t ulSequenceNum;
    TickType_t xCreatedTick;
    char cPayload[48];
} CommMessage_t;

/*-----------------------------------------------------------*/
/* 2. STATISTICS (EXACT ACCOUNTING: Gen=Proc+Drop+Overw+Flsh)*/
/*-----------------------------------------------------------*/
typedef struct {
    uint32_t ulGenerated;
    uint32_t ulProcessed;
    uint32_t ulDropped;
    uint32_t ulOverwritten;         /* Older TLM superseded in 1-slot mailbox */
    uint32_t ulFlushed;             /* Flushed TLM / NACKed CMD on transition */
    uint32_t ulMiss;
    uint32_t ulStale;
    uint32_t ulDelaySum;
    uint32_t ulDelayMax;
} TypeStats_t;

typedef struct {
    TypeStats_t xType[MSG_TYPE_COUNT];
    TickType_t xStartTick;
    TickType_t xLastStaleTick;
    UBaseType_t uxMaxEmgDepth;
    UBaseType_t uxMaxCmdDepth;
    UBaseType_t uxMaxTlmDepth;
    uint32_t ulEmgBlockMaxMs;
} PhaseStats_t;

static PhaseStats_t xStats[PHASE_COUNT];
static const uint32_t ulDeadlineMs[MSG_TYPE_COUNT] = {
    DEADLINE_TLM_MS, DEADLINE_CMD_MS, DEADLINE_EMG_MS
};

/*-----------------------------------------------------------*/
/* 3. GLOBAL HANDLES & SHARED STATE                          */
/*-----------------------------------------------------------*/
static QueueHandle_t xEmergencyQueue = NULL;
static QueueHandle_t xCommandQueue   = NULL;
static QueueHandle_t xTelemetryQueue = NULL;

/* Lock discipline: xPhaseMutex and xPrintMutex are NEVER nested.
 * xPhaseMutex wraps only fast, non-blocking phase/queue operations. */
static SemaphoreHandle_t xPrintMutex = NULL;
static SemaphoreHandle_t xPhaseMutex = NULL;

static TaskHandle_t xTelemetryHandle  = NULL;
static TaskHandle_t xCommandHandle    = NULL;
static TaskHandle_t xEmergencyHandle  = NULL;
static TaskHandle_t xLoggerHandle     = NULL;
static TaskHandle_t xEmgHandlerHandle = NULL;

static volatile MissionPhase_t eCurrentPhase = PHASE_PRE_MISSION;
static volatile BaseType_t xProducersActive  = pdTRUE;
static volatile BaseType_t xConsumersActive  = pdTRUE;
static volatile uint32_t ulProducersDone     = 0;
static volatile uint32_t ulConsumersDone     = 0;

/*-----------------------------------------------------------*/
/* 4. HELPER FUNCTIONS                                       */
/*-----------------------------------------------------------*/
static const char* prvGetPhaseName(MissionPhase_t ePhase) {
    switch (ePhase) {
    case PHASE_PRE_MISSION:     return "PRE-MISSION";
    case PHASE_LAUNCH:          return "LAUNCH";
    case PHASE_ASCENT:          return "ASCENT";
    case PHASE_ORBIT_INSERTION: return "ORBIT";
    default:                    return "UNKNOWN";
    }
}

static const char* prvGetTypeName(MessageType_t eType) {
    return (eType == MSG_EMERGENCY) ? "EMERGENCY" :
           (eType == MSG_GROUND_CMD) ? "GROUND_CMD" : "TELEMETRY";
}

static uint32_t prvMs(TickType_t xTicks) {
    return (uint32_t)(xTicks * portTICK_PERIOD_MS);
}

static void prvSafePrint(const char* pcFormat, ...) {
    va_list args;
    if (xSemaphoreTake(xPrintMutex, portMAX_DELAY) == pdTRUE) {
        va_start(args, pcFormat);
        vprintf(pcFormat, args);
        va_end(args);
        fflush(stdout);
        xSemaphoreGive(xPrintMutex);
    }
}

static UBaseType_t prvTotalQueuedMessages(void) {
    return uxQueueMessagesWaiting(xEmergencyQueue) +
           uxQueueMessagesWaiting(xCommandQueue) +
           uxQueueMessagesWaiting(xTelemetryQueue);
}

/*-----------------------------------------------------------*/
/* 5. TASK DEFINITIONS                                       */
/*-----------------------------------------------------------*/
static void prvPrintReport(void);

static void prvPhaseChange(MissionPhase_t eNew, const char* pcNote) {
    TickType_t xNow = xTaskGetTickCount();
    CommMessage_t xOldMsg;
    uint32_t ulFlushedTlm = 0;
    uint32_t ulNackedCmd = 0;
    uint32_t ulNackedIds[CMD_QUEUE_LENGTH];
    MissionPhase_t eNackedPhases[CMD_QUEUE_LENGTH];
    uint32_t i;

    if (xSemaphoreTake(xPhaseMutex, portMAX_DELAY) == pdTRUE) {
        xNow = xTaskGetTickCount();
        eCurrentPhase = eNew;
        xStats[eNew].xStartTick = xNow;

        /* 1. Flush perishable old-phase telemetry and record count */
        while (xQueueReceive(xTelemetryQueue, &xOldMsg, 0) == pdPASS) {
            taskENTER_CRITICAL();
            xStats[xOldMsg.ePhase].xType[MSG_TELEMETRY].ulFlushed++;
            taskEXIT_CRITICAL();
            ulFlushedTlm++;
        }

        /* 2. Drain obsolete old-phase commands to explicitly NACK them */
        while (xQueueReceive(xCommandQueue, &xOldMsg, 0) == pdPASS) {
            taskENTER_CRITICAL();
            xStats[xOldMsg.ePhase].xType[MSG_GROUND_CMD].ulFlushed++;
            taskEXIT_CRITICAL();
            if (ulNackedCmd < CMD_QUEUE_LENGTH) {
                ulNackedIds[ulNackedCmd] = xOldMsg.ulSequenceNum;
                eNackedPhases[ulNackedCmd] = xOldMsg.ePhase;
            }
            ulNackedCmd++;
        }

        xSemaphoreGive(xPhaseMutex);
    }

    prvSafePrint("\n[TICK %lu] === PHASE CHANGE: %s (%s) ===\n",
        (unsigned long)xNow, prvGetPhaseName(eNew), pcNote);
    if (ulFlushedTlm > 0) {
        prvSafePrint("[TRANSITION] Flushed %lu perishable old-phase TELEMETRY sample(s)\n",
            (unsigned long)ulFlushedTlm);
    }
    for (i = 0; i < ulNackedCmd; i++) {
        prvSafePrint("[NACK][TRANSITION] Rejected obsolete %s GROUND_CMD #%lu (reported to ground)\n",
            prvGetPhaseName(eNackedPhases[i]), (unsigned long)ulNackedIds[i]);
    }
}

/* Mission Phase Controller */
static void vMissionControlTask(void* pvParameters) {
    (void)pvParameters;

    prvSafePrint("##### FINAL MULTI-QUEUE ARCHITECTURE | MODE: %s #####\n",
        ISSUE_MODE ? "STRESS (Ascent load raised)" : "NORMAL");
    prvSafePrint("Ascent load: TLM %d ms + CMD %d ms = %.1f msg/s | Downlink Logger = %.1f msg/s (unchanged %d ms)\n",
        TLM_PERIOD_ASCENT_MS, CMD_PERIOD_ASCENT_MS,
        1000.0 / TLM_PERIOD_ASCENT_MS + 1000.0 / CMD_PERIOD_ASCENT_MS,
        1000.0 / LOGGER_PROCESS_MS, LOGGER_PROCESS_MS);

    prvPhaseChange(PHASE_PRE_MISSION, "Emergency Standby");
    vTaskPrioritySet(xTelemetryHandle, tskIDLE_PRIORITY + 1);
    vTaskPrioritySet(xCommandHandle, tskIDLE_PRIORITY + 1);
    vTaskDelay(pdMS_TO_TICKS(2000));

    prvPhaseChange(PHASE_LAUNCH, "Telemetry Priority UP");
    vTaskPrioritySet(xTelemetryHandle, tskIDLE_PRIORITY + 3);
    vTaskPrioritySet(xCommandHandle, tskIDLE_PRIORITY + 1);
    vTaskDelay(pdMS_TO_TICKS(4000));

    prvPhaseChange(PHASE_ASCENT, "Max Telemetry Load");
    vTaskPrioritySet(xTelemetryHandle, tskIDLE_PRIORITY + 3);
    vTaskPrioritySet(xCommandHandle, tskIDLE_PRIORITY + 2);
    vTaskDelay(pdMS_TO_TICKS(4000));

    prvPhaseChange(PHASE_ORBIT_INSERTION, "Ground CMD Priority UP");
    vTaskPrioritySet(xTelemetryHandle, tskIDLE_PRIORITY + 1);
    vTaskPrioritySet(xCommandHandle, tskIDLE_PRIORITY + 3);
    vTaskDelay(pdMS_TO_TICKS(5000));

    /* Cooperative, deadlock-free shutdown (no vTaskSuspend holding mutexes) */
    xProducersActive = pdFALSE;
    xTaskNotifyGive(xTelemetryHandle);
    xTaskNotifyGive(xCommandHandle);
    xTaskNotifyGive(xEmergencyHandle);
    while (ulProducersDone < 3) {
        vTaskDelay(pdMS_TO_TICKS(10));
    }

    prvSafePrint("\n[TICK %lu] === MISSION COMPLETE | producers stopped cleanly, %lu msg(s) draining ===\n",
        (unsigned long)xTaskGetTickCount(), (unsigned long)prvTotalQueuedMessages());

    while (prvTotalQueuedMessages() > 0) {
        xTaskNotifyGive(xLoggerHandle);
        vTaskDelay(pdMS_TO_TICKS(20));
    }

    xConsumersActive = pdFALSE;
    xTaskNotifyGive(xLoggerHandle);
    while (ulConsumersDone < 2) {
        vTaskDelay(pdMS_TO_TICKS(10));
    }

    prvPrintReport();
    exit(0);
}

/* Telemetry Task: 1-slot overwrite mailbox with exact overwrite accounting */
static void vTelemetryTask(void* pvParameters) {
    uint32_t ulSeq = 0;
    CommMessage_t xMsg;
    CommMessage_t xPrevMsg;
    MissionPhase_t ePhaseSnap;
    TickType_t xCycleDelay;
    (void)pvParameters;

    while (xProducersActive) {
        xCycleDelay = pdMS_TO_TICKS(TLM_PERIOD_PRE_MS);

        if (xSemaphoreTake(xPhaseMutex, portMAX_DELAY) == pdTRUE) {
            ePhaseSnap = eCurrentPhase;
            if (ePhaseSnap == PHASE_LAUNCH)               xCycleDelay = pdMS_TO_TICKS(TLM_PERIOD_LAUNCH_MS);
            else if (ePhaseSnap == PHASE_ASCENT)          xCycleDelay = pdMS_TO_TICKS(TLM_PERIOD_ASCENT_MS);
            else if (ePhaseSnap == PHASE_ORBIT_INSERTION) xCycleDelay = pdMS_TO_TICKS(TLM_PERIOD_ORBIT_MS);

            xMsg.eType = MSG_TELEMETRY;
            xMsg.ePhase = ePhaseSnap;
            xMsg.ulSequenceNum = ++ulSeq;
            xMsg.xCreatedTick = xTaskGetTickCount();
            snprintf(xMsg.cPayload, sizeof(xMsg.cPayload), "Alt/Vel Telemetry #%lu", (unsigned long)ulSeq);

            taskENTER_CRITICAL();
            xStats[ePhaseSnap].xType[MSG_TELEMETRY].ulGenerated++;
            taskEXIT_CRITICAL();

            /* Pop any unread sample atomically under xPhaseMutex for exact accounting */
            if (xQueueReceive(xTelemetryQueue, &xPrevMsg, 0) == pdPASS) {
                taskENTER_CRITICAL();
                xStats[xPrevMsg.ePhase].xType[MSG_TELEMETRY].ulOverwritten++;
                taskEXIT_CRITICAL();
            }
            xQueueOverwrite(xTelemetryQueue, &xMsg);

            taskENTER_CRITICAL();
            if (1 > xStats[ePhaseSnap].uxMaxTlmDepth) {
                xStats[ePhaseSnap].uxMaxTlmDepth = 1;
            }
            taskEXIT_CRITICAL();

            xSemaphoreGive(xPhaseMutex);
            xTaskNotifyGive(xLoggerHandle);
        }

        ulTaskNotifyTake(pdTRUE, xCycleDelay);
    }

    taskENTER_CRITICAL();
    ulProducersDone++;
    taskEXIT_CRITICAL();
    for (;;) {
        vTaskDelay(portMAX_DELAY);
    }
}

/* Ground Command Task: Dedicated FIFO xCommandQueue (size 5) */
static void vCommandTask(void* pvParameters) {
    uint32_t ulCmdId = 0;
    CommMessage_t xMsg;
    MissionPhase_t ePhaseSnap;
    TickType_t xDelay;
    BaseType_t xDidGen;
    BaseType_t xSent;
    UBaseType_t uxDepth;
    (void)pvParameters;

    while (xProducersActive) {
        xDidGen = pdFALSE;
        xSent = pdFALSE;
        xDelay = pdMS_TO_TICKS(CMD_IDLE_MS);

        if (xSemaphoreTake(xPhaseMutex, portMAX_DELAY) == pdTRUE) {
            ePhaseSnap = eCurrentPhase;
            if (ePhaseSnap == PHASE_ORBIT_INSERTION || ePhaseSnap == PHASE_ASCENT) {
                xMsg.eType = MSG_GROUND_CMD;
                xMsg.ePhase = ePhaseSnap;
                xMsg.ulSequenceNum = ++ulCmdId;
                xMsg.xCreatedTick = xTaskGetTickCount();
                snprintf(xMsg.cPayload, sizeof(xMsg.cPayload), "Orbit Adjust CMD #%lu", (unsigned long)ulCmdId);

                taskENTER_CRITICAL();
                xStats[ePhaseSnap].xType[MSG_GROUND_CMD].ulGenerated++;
                taskEXIT_CRITICAL();
                xDidGen = pdTRUE;

                if (xQueueSend(xCommandQueue, &xMsg, 0) == pdPASS) {
                    xSent = pdTRUE;
                    uxDepth = uxQueueMessagesWaiting(xCommandQueue);
                    taskENTER_CRITICAL();
                    if (uxDepth > xStats[ePhaseSnap].uxMaxCmdDepth) {
                        xStats[ePhaseSnap].uxMaxCmdDepth = uxDepth;
                    }
                    taskEXIT_CRITICAL();
                }
                else {
                    taskENTER_CRITICAL();
                    xStats[ePhaseSnap].xType[MSG_GROUND_CMD].ulDropped++;
                    taskEXIT_CRITICAL();
                }

                xDelay = pdMS_TO_TICKS(ePhaseSnap == PHASE_ASCENT ? CMD_PERIOD_ASCENT_MS : CMD_PERIOD_ORBIT_MS);
            }
            xSemaphoreGive(xPhaseMutex);
        }

        if (xDidGen) {
            if (xSent) {
                xTaskNotifyGive(xLoggerHandle);
            }
            else {
                prvSafePrint("[WARN][TICK %lu] Ground CMD Queue FULL! Dropped #%lu (command never executed)\n",
                    (unsigned long)xTaskGetTickCount(), (unsigned long)ulCmdId);
            }
        }

        ulTaskNotifyTake(pdTRUE, xDelay);
    }

    taskENTER_CRITICAL();
    ulProducersDone++;
    taskEXIT_CRITICAL();
    for (;;) {
        vTaskDelay(portMAX_DELAY);
    }
}

/* Emergency Producer Task: Uses portMAX_DELAY (honest block-time measurement) */
static void vEmergencyTask(void* pvParameters) {
    uint32_t ulAlertCount = 0;
    CommMessage_t xMsg;
    TickType_t xBefore;
    uint32_t ulBlockMs;
    UBaseType_t uxDepth;
    (void)pvParameters;

    while (xProducersActive) {
        ulTaskNotifyTake(pdTRUE, pdMS_TO_TICKS(EMG_PERIOD_MS));
        if (!xProducersActive) {
            break;
        }

        xMsg.eType = MSG_EMERGENCY;
        xMsg.ePhase = eCurrentPhase;
        xMsg.ulSequenceNum = ++ulAlertCount;
        xMsg.xCreatedTick = xTaskGetTickCount();
        snprintf(xMsg.cPayload, sizeof(xMsg.cPayload), "CRITICAL PRESSURE ANOMALY #%lu", (unsigned long)ulAlertCount);

        taskENTER_CRITICAL();
        xStats[xMsg.ePhase].xType[MSG_EMERGENCY].ulGenerated++;
        taskEXIT_CRITICAL();

        xBefore = xTaskGetTickCount();
        xQueueSend(xEmergencyQueue, &xMsg, portMAX_DELAY);
        ulBlockMs = prvMs(xTaskGetTickCount() - xBefore);

        uxDepth = uxQueueMessagesWaiting(xEmergencyQueue);
        taskENTER_CRITICAL();
        if (ulBlockMs > xStats[xMsg.ePhase].ulEmgBlockMaxMs) {
            xStats[xMsg.ePhase].ulEmgBlockMaxMs = ulBlockMs;
        }
        if (uxDepth > xStats[xMsg.ePhase].uxMaxEmgDepth) {
            xStats[xMsg.ePhase].uxMaxEmgDepth = uxDepth;
        }
        taskEXIT_CRITICAL();

        /* Let vEmergencyHandlerTask handle the alert immediately before printing */
        taskYIELD();

        prvSafePrint("[ALERT][TICK %lu] >>> EMERGENCY TRIGGERED (Dedicated Queue | Block: %lu ms) <<<\n",
            (unsigned long)xTaskGetTickCount(), (unsigned long)ulBlockMs);
    }

    taskENTER_CRITICAL();
    ulProducersDone++;
    taskEXIT_CRITICAL();
    for (;;) {
        vTaskDelay(portMAX_DELAY);
    }
}

/* Dedicated Safety Handler Task: Preempts Logger so Emergency never waits 150 ms */
static void vEmergencyHandlerTask(void* pvParameters) {
    CommMessage_t xMsg;
    TickType_t xNow;
    MissionPhase_t eNow;
    uint32_t ulDelayMs;
    BaseType_t xMiss;
    BaseType_t xStale;
    TypeStats_t* pxT;
    (void)pvParameters;

    for (;;) {
        if (xQueueReceive(xEmergencyQueue, &xMsg, pdMS_TO_TICKS(50)) == pdPASS) {
            xNow = xTaskGetTickCount();
            eNow = eCurrentPhase;
            ulDelayMs = prvMs(xNow - xMsg.xCreatedTick);
            xMiss = (ulDelayMs > ulDeadlineMs[MSG_EMERGENCY]);
            xStale = (xMsg.ePhase != eNow);

            taskENTER_CRITICAL();
            pxT = &xStats[xMsg.ePhase].xType[MSG_EMERGENCY];
            pxT->ulProcessed++;
            pxT->ulDelaySum += ulDelayMs;
            if (ulDelayMs > pxT->ulDelayMax) pxT->ulDelayMax = ulDelayMs;
            if (xMiss) pxT->ulMiss++;
            if (xStale) {
                pxT->ulStale++;
                xStats[eNow].xLastStaleTick = xNow;
            }
            taskEXIT_CRITICAL();

            prvSafePrint("[SAFETY][Tick:%5lu][Phase:%-11s][Delay:%4lu ms] %-10s | %s%s%s\n",
                (unsigned long)xNow,
                prvGetPhaseName(xMsg.ePhase),
                (unsigned long)ulDelayMs,
                prvGetTypeName(xMsg.eType),
                xMsg.cPayload,
                xMiss ? "  <<MISS" : "",
                xStale ? "  <<STALE" : "");
        }
        else if (!xConsumersActive && uxQueueMessagesWaiting(xEmergencyQueue) == 0) {
            break;
        }
    }

    taskENTER_CRITICAL();
    ulConsumersDone++;
    taskEXIT_CRITICAL();
    for (;;) {
        vTaskDelay(portMAX_DELAY);
    }
}

/* Downlink Logger Task: Priority polls CMD before TLM; keeps exact 150 ms delay */
static void vLoggerTask(void* pvParameters) {
    CommMessage_t xMsg;
    TickType_t xNow;
    MissionPhase_t eNow;
    BaseType_t xGotMsg;
    BaseType_t xMiss;
    BaseType_t xStale;
    uint32_t ulDelayMs;
    UBaseType_t uxCmdQ = 0;
    UBaseType_t uxTlmQ = 0;
    TypeStats_t* pxT;
    (void)pvParameters;

    for (;;) {
        xGotMsg = pdFALSE;
        eNow = eCurrentPhase;
        xNow = xTaskGetTickCount();

        /* Atomically dequeue highest-priority ready downlink packet + phase snapshot */
        if (xSemaphoreTake(xPhaseMutex, portMAX_DELAY) == pdTRUE) {
            eNow = eCurrentPhase;
            if (xQueueReceive(xCommandQueue, &xMsg, 0) == pdPASS) {
                xGotMsg = pdTRUE;
            }
            else if (xQueueReceive(xTelemetryQueue, &xMsg, 0) == pdPASS) {
                xGotMsg = pdTRUE;
            }
            xNow = xTaskGetTickCount();
            uxCmdQ = uxQueueMessagesWaiting(xCommandQueue);
            uxTlmQ = uxQueueMessagesWaiting(xTelemetryQueue);
            xSemaphoreGive(xPhaseMutex);
        }

        if (!xGotMsg) {
            if (!xConsumersActive) {
                break;
            }
            ulTaskNotifyTake(pdTRUE, pdMS_TO_TICKS(50));
            continue;
        }

        ulDelayMs = prvMs(xNow - xMsg.xCreatedTick);
        xMiss = (ulDelayMs > ulDeadlineMs[xMsg.eType]);
        xStale = (xMsg.ePhase != eNow);

        taskENTER_CRITICAL();
        pxT = &xStats[xMsg.ePhase].xType[xMsg.eType];
        pxT->ulProcessed++;
        pxT->ulDelaySum += ulDelayMs;
        if (ulDelayMs > pxT->ulDelayMax) pxT->ulDelayMax = ulDelayMs;
        if (xMiss) pxT->ulMiss++;
        if (xStale) {
            pxT->ulStale++;
            xStats[eNow].xLastStaleTick = xNow;
        }
        taskEXIT_CRITICAL();

        prvSafePrint("[LOG][Tick:%5lu][Phase:%-11s][CMD:%lu/5 TLM:%lu/1][Delay:%4lu ms] %-10s | %s%s%s\n",
            (unsigned long)xNow,
            prvGetPhaseName(xMsg.ePhase),
            (unsigned long)uxCmdQ,
            (unsigned long)uxTlmQ,
            (unsigned long)ulDelayMs,
            prvGetTypeName(xMsg.eType),
            xMsg.cPayload,
            xMiss ? "  <<MISS" : "",
            xStale ? "  <<STALE" : "");

        /* Exact same 150 ms downlink processing delay as Week 14 */
        vTaskDelay(pdMS_TO_TICKS(LOGGER_PROCESS_MS));
    }

    taskENTER_CRITICAL();
    ulConsumersDone++;
    taskEXIT_CRITICAL();
    for (;;) {
        vTaskDelay(portMAX_DELAY);
    }
}

/*-----------------------------------------------------------*/
/* 6. FINAL REPORT (EXACT ACCOUNTING & PER-QUEUE METRICS)    */
/*-----------------------------------------------------------*/
static void prvPrintReport(void) {
    int p, t;
    uint32_t ulGen = 0, ulProc = 0, ulDrop = 0, ulOverw = 0, ulFlsh = 0;
    uint32_t ulMiss = 0, ulStale = 0, ulCritDrop = 0, ulNackedCmds = 0;
    UBaseType_t uxMaxEmg = 0, uxMaxCmd = 0;
    uint32_t ulEmgBlockMax = 0, ulEmgDelayMax = 0;
    uint32_t ulAccounted;

    printf("\n==========================================================================================\n");
    printf(" MISSION COMMUNICATION REPORT (FINAL ARCHITECTURE) - %s\n",
        ISSUE_MODE ? "STRESS MODE (13.3 msg/s vs 6.7 msg/s logger)" : "NORMAL MODE");
    printf("==========================================================================================\n");
    printf(" %-11s %-10s | %4s %4s %4s %5s %4s | %4s %5s | %6s %6s | %5s\n",
        "Phase", "Type", "Gen", "Proc", "Drop", "Overw", "Flsh", "Miss", "Stale", "AvgDly", "MaxDly", "Limit");
    printf("------------------------------------------------------------------------------------------\n");
    for (p = 0; p < PHASE_COUNT; p++) {
        for (t = 0; t < MSG_TYPE_COUNT; t++) {
            TypeStats_t* x = &xStats[p].xType[t];
            if (x->ulGenerated == 0) continue;
            printf(" %-11s %-10s | %4lu %4lu %4lu %5lu %4lu | %4lu %5lu | %4lums %4lums | %3lums\n",
                prvGetPhaseName((MissionPhase_t)p), prvGetTypeName((MessageType_t)t),
                (unsigned long)x->ulGenerated, (unsigned long)x->ulProcessed,
                (unsigned long)x->ulDropped, (unsigned long)x->ulOverwritten, (unsigned long)x->ulFlushed,
                (unsigned long)x->ulMiss, (unsigned long)x->ulStale,
                (unsigned long)(x->ulProcessed ? x->ulDelaySum / x->ulProcessed : 0),
                (unsigned long)x->ulDelayMax, (unsigned long)ulDeadlineMs[t]);

            ulGen += x->ulGenerated;
            ulProc += x->ulProcessed;
            ulDrop += x->ulDropped;
            ulOverw += x->ulOverwritten;
            ulFlsh += x->ulFlushed;
            ulMiss += x->ulMiss;
            ulStale += x->ulStale;
            if (t == MSG_EMERGENCY || t == MSG_GROUND_CMD) ulCritDrop += x->ulDropped;
            if (t == MSG_GROUND_CMD) ulNackedCmds += x->ulFlushed;
            if (t == MSG_EMERGENCY && x->ulDelayMax > ulEmgDelayMax) ulEmgDelayMax = x->ulDelayMax;
        }
    }
    ulAccounted = ulProc + ulDrop + ulOverw + ulFlsh;
    printf("------------------------------------------------------------------------------------------\n");
    printf(" %-22s | %4lu %4lu %4lu %5lu %4lu | %4lu %5lu |\n", "TOTAL",
        (unsigned long)ulGen, (unsigned long)ulProc, (unsigned long)ulDrop,
        (unsigned long)ulOverw, (unsigned long)ulFlsh, (unsigned long)ulMiss, (unsigned long)ulStale);
    printf(" Accounting check: Gen (%lu) == Proc+Drop+Overw+Flsh (%lu) -> %s\n",
        (unsigned long)ulGen, (unsigned long)ulAccounted,
        (ulGen == ulAccounted) ? "EXACT MATCH" : "MISMATCH");

    printf("\n %-11s | %7s | %7s | %7s | %22s | %11s\n",
        "Phase", "EMG max", "CMD max", "TLM mbx", "Old-phase backlog gone", "EMG blocked");
    printf("------------------------------------------------------------------------------------------\n");
    for (p = 0; p < PHASE_COUNT; p++) {
        PhaseStats_t* s = &xStats[p];
        uint32_t ulDrain = (s->xLastStaleTick > s->xStartTick) ? prvMs(s->xLastStaleTick - s->xStartTick) : 0;
        printf(" %-11s | %5lu/%-1d | %5lu/%-1d | %5lu/%-1d | %15lu ms in | %8lu ms\n",
            prvGetPhaseName((MissionPhase_t)p),
            (unsigned long)s->uxMaxEmgDepth, EMG_QUEUE_LENGTH,
            (unsigned long)s->uxMaxCmdDepth, CMD_QUEUE_LENGTH,
            (unsigned long)s->uxMaxTlmDepth, TLM_QUEUE_LENGTH,
            (unsigned long)ulDrain,
            (unsigned long)s->ulEmgBlockMaxMs);
        if (s->uxMaxEmgDepth > uxMaxEmg) uxMaxEmg = s->uxMaxEmgDepth;
        if (s->uxMaxCmdDepth > uxMaxCmd) uxMaxCmd = s->uxMaxCmdDepth;
        if (s->ulEmgBlockMaxMs > ulEmgBlockMax) ulEmgBlockMax = s->ulEmgBlockMaxMs;
    }

    printf("\n VERDICT\n");
    printf("  [%s] No critical drops (EMG/CMD)      (%lu dropped; %lu old-phase CMD NACKed)\n",
        ulCritDrop ? "FAIL" : " OK ", (unsigned long)ulCritDrop, (unsigned long)ulNackedCmds);
    printf("  [INFO] Telemetry latest-value policy  (%lu superseded by newer sample, %lu unhandled drops)\n",
        (unsigned long)ulOverw, (unsigned long)ulDrop);
    printf("  [%s] All delays within tolerance      (%lu late; EMG max %lu ms / %d ms)\n",
        ulMiss ? "FAIL" : " OK ", (unsigned long)ulMiss, (unsigned long)ulEmgDelayMax, DEADLINE_EMG_MS);
    printf("  [%s] Critical FIFO queues never full  (EMG max %lu/%d, CMD max %lu/%d)\n",
        (uxMaxEmg >= EMG_QUEUE_LENGTH || uxMaxCmd >= CMD_QUEUE_LENGTH) ? "FAIL" : " OK ",
        (unsigned long)uxMaxEmg, EMG_QUEUE_LENGTH, (unsigned long)uxMaxCmd, CMD_QUEUE_LENGTH);
    printf("  [%s] No stale data processed          (%lu stale; %lu flushed/NACKed cleanly)\n",
        ulStale ? "FAIL" : " OK ", (unsigned long)ulStale, (unsigned long)ulFlsh);
    printf("  [%s] Emergency never blocked          (max %lu ms with portMAX_DELAY)\n",
        ulEmgBlockMax ? "FAIL" : " OK ", (unsigned long)ulEmgBlockMax);
    printf("\n Gen = created, Proc = processed, Drop = lost on full FIFO queue,\n");
    printf(" Overw = older TLM replaced in 1-slot mailbox, Flsh = flushed TLM / NACKed CMD on phase change,\n");
    printf(" Miss = delay over limit, Stale = processed after creation phase ended\n");
    printf("==========================================================================================\n");
    fflush(stdout);
}

/*-----------------------------------------------------------*/
/* 7. MAIN ENTRY POINT                                       */
/*-----------------------------------------------------------*/
int main(void) {
    memset(xStats, 0, sizeof(xStats));
    xPrintMutex = xSemaphoreCreateMutex();
    xPhaseMutex = xSemaphoreCreateMutex();

    xEmergencyQueue = xQueueCreate(EMG_QUEUE_LENGTH, sizeof(CommMessage_t));
    xCommandQueue   = xQueueCreate(CMD_QUEUE_LENGTH, sizeof(CommMessage_t));
    xTelemetryQueue = xQueueCreate(TLM_QUEUE_LENGTH, sizeof(CommMessage_t));

    if (xEmergencyQueue != NULL && xCommandQueue != NULL && xTelemetryQueue != NULL &&
        xPrintMutex != NULL && xPhaseMutex != NULL) {

        xTaskCreate(vMissionControlTask,   "MissionCtrl", configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 4, NULL);
        xTaskCreate(vEmergencyTask,        "Emergency",   configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 4, &xEmergencyHandle);
        xTaskCreate(vEmergencyHandlerTask, "EmgHandler",  configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 4, &xEmgHandlerHandle);
        xTaskCreate(vLoggerTask,           "Logger",      configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 3, &xLoggerHandle);
        xTaskCreate(vTelemetryTask,        "Telemetry",   configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 2, &xTelemetryHandle);
        xTaskCreate(vCommandTask,          "GroundCMD",   configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 1, &xCommandHandle);

        vTaskStartScheduler();
    }

    for (;;);
    return 0;
}
