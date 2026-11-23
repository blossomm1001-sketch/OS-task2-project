#include <stdio.h>
#include <stdlib.h>
#include <stdarg.h>
#include <string.h>
#include "FreeRTOS.h"
#include "task.h"
#include "queue.h"
#include "semphr.h"

#ifndef ISSUE_MODE
#define ISSUE_MODE               1      /* 0 = normal (main.c), 1 = stress */
#endif

#define QUEUE_LENGTH             10     /* same as main.c */
#define LOGGER_PROCESS_MS        150    /* same as main.c */

#define TLM_PERIOD_PRE_MS        1500
#define TLM_PERIOD_LAUNCH_MS     250
#define TLM_PERIOD_ORBIT_MS      1000
#define CMD_PERIOD_ORBIT_MS      600
#define CMD_IDLE_MS              500
#define EMG_PERIOD_MS            4500

#if (ISSUE_MODE == 0)
#define TLM_PERIOD_ASCENT_MS     250    /* main.c */
#define CMD_PERIOD_ASCENT_MS     600    /* main.c */
#else
#define TLM_PERIOD_ASCENT_MS     100    /* STRESS: 2.5x telemetry rate */
#define CMD_PERIOD_ASCENT_MS     300    /* STRESS: 2x command rate     */
#endif


#define DEADLINE_TLM_MS          500
#define DEADLINE_CMD_MS          400
#define DEADLINE_EMG_MS          50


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

typedef struct {
    uint32_t ulGenerated;
    uint32_t ulProcessed;
    uint32_t ulDropped;
    uint32_t ulMiss;
    uint32_t ulStale;
    uint32_t ulDelaySum;
    uint32_t ulDelayMax;
} TypeStats_t;

typedef struct {
    TypeStats_t xType[MSG_TYPE_COUNT];
    TickType_t xStartTick;
    TickType_t xLastStaleTick;      /* last previous-phase msg processed */
    UBaseType_t uxMaxBacklog;
    uint32_t ulEmgBlockMaxMs;
} PhaseStats_t;

static PhaseStats_t xStats[PHASE_COUNT];
static const uint32_t ulDeadlineMs[MSG_TYPE_COUNT] = { DEADLINE_TLM_MS, DEADLINE_CMD_MS, DEADLINE_EMG_MS };

static QueueHandle_t xCommQueue = NULL;
static SemaphoreHandle_t xPrintMutex = NULL;

static TaskHandle_t xTelemetryHandle = NULL;
static TaskHandle_t xCommandHandle = NULL;
static TaskHandle_t xEmergencyHandle = NULL;
static TaskHandle_t xLoggerHandle = NULL;

static volatile MissionPhase_t eCurrentPhase = PHASE_PRE_MISSION;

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

static void prvStatGenerated(const CommMessage_t* pxMsg) {
    taskENTER_CRITICAL();
    xStats[pxMsg->ePhase].xType[pxMsg->eType].ulGenerated++;
    taskEXIT_CRITICAL();
}

static void prvStatDropped(const CommMessage_t* pxMsg) {
    taskENTER_CRITICAL();
    xStats[pxMsg->ePhase].xType[pxMsg->eType].ulDropped++;
    taskEXIT_CRITICAL();
}

static void prvBacklogBar(char* pcBuf, UBaseType_t uxUsed) {
    UBaseType_t i;
    for (i = 0; i < QUEUE_LENGTH; i++) pcBuf[i] = (i < uxUsed) ? '#' : '.';
    pcBuf[QUEUE_LENGTH] = '\0';
}

static void prvPrintReport(void);

static void prvPhaseChange(MissionPhase_t eNew, const char* pcNote) {
    CommMessage_t xHead;
    UBaseType_t uxBacklog = uxQueueMessagesWaiting(xCommQueue);
    TickType_t xNow = xTaskGetTickCount();

    eCurrentPhase = eNew;
    xStats[eNew].xStartTick = xNow;
    prvSafePrint("\n[TICK %lu] === PHASE CHANGE: %s (%s) ===\n", (unsigned long)xNow, prvGetPhaseName(eNew), pcNote);
    if (uxBacklog > 0 && xQueuePeek(xCommQueue, &xHead, 0) == pdPASS) {
        prvSafePrint("[TRANSITION] %lu msg(s) carried over from previous phase; oldest is %lu ms old\n",
            (unsigned long)uxBacklog, (unsigned long)prvMs(xNow - xHead.xCreatedTick));
    }
}

/* Mission Phase Controller (same phases / priorities / durations as main.c) */
static void vMissionControlTask(void* pvParameters) {
    (void)pvParameters;

    prvSafePrint("##### MODE: %s #####\n", ISSUE_MODE ? "STRESS (Ascent load raised)" : "NORMAL (same load as main.c)");
    prvSafePrint("Ascent load: TLM every %d ms + CMD every %d ms = %.1f msg/s | Logger capacity = %.1f msg/s\n",
        TLM_PERIOD_ASCENT_MS, CMD_PERIOD_ASCENT_MS,
        1000.0 / TLM_PERIOD_ASCENT_MS + 1000.0 / CMD_PERIOD_ASCENT_MS, 1000.0 / LOGGER_PROCESS_MS);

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

    /* Stop producers, drain the queue, report, exit */
    vTaskSuspend(xTelemetryHandle);
    vTaskSuspend(xCommandHandle);
    vTaskSuspend(xEmergencyHandle);
    prvSafePrint("\n[TICK %lu] === MISSION SIMULATION COMPLETE | producers stopped, %lu msg(s) left in queue ===\n",
        (unsigned long)xTaskGetTickCount(), (unsigned long)uxQueueMessagesWaiting(xCommQueue));
    while (uxQueueMessagesWaiting(xCommQueue) > 0) vTaskDelay(pdMS_TO_TICKS(50));
    vTaskDelay(pdMS_TO_TICKS(LOGGER_PROCESS_MS + 20));
    vTaskSuspend(xLoggerHandle);

    prvPrintReport();
    exit(0);
}

/* Telemetry Task (same as main.c, phase period table above) */
static void vTelemetryTask(void* pvParameters) {
    (void)pvParameters;
    uint32_t ulSeq = 0;
    CommMessage_t xMsg;
    TickType_t xCycleDelay;

    for (;;) {
        if (eCurrentPhase == PHASE_LAUNCH)               xCycleDelay = pdMS_TO_TICKS(TLM_PERIOD_LAUNCH_MS);
        else if (eCurrentPhase == PHASE_ASCENT)          xCycleDelay = pdMS_TO_TICKS(TLM_PERIOD_ASCENT_MS);
        else if (eCurrentPhase == PHASE_ORBIT_INSERTION) xCycleDelay = pdMS_TO_TICKS(TLM_PERIOD_ORBIT_MS);
        else                                             xCycleDelay = pdMS_TO_TICKS(TLM_PERIOD_PRE_MS);

        xMsg.eType = MSG_TELEMETRY;
        xMsg.ePhase = eCurrentPhase;
        xMsg.ulSequenceNum = ++ulSeq;
        xMsg.xCreatedTick = xTaskGetTickCount();
        snprintf(xMsg.cPayload, sizeof(xMsg.cPayload), "Alt/Vel Telemetry #%lu", (unsigned long)ulSeq);
        prvStatGenerated(&xMsg);

        if (xQueueSend(xCommQueue, &xMsg, pdMS_TO_TICKS(50)) != pdPASS) {
            prvStatDropped(&xMsg);
            prvSafePrint("[WARN][TICK %lu] Telemetry Queue FULL! Dropped #%lu\n",
                (unsigned long)xTaskGetTickCount(), (unsigned long)ulSeq);
        }
        vTaskDelay(xCycleDelay);
    }
}

static void vCommandTask(void* pvParameters) {
    (void)pvParameters;
    uint32_t ulCmdId = 0;
    CommMessage_t xMsg;

    for (;;) {
        if (eCurrentPhase == PHASE_ORBIT_INSERTION || eCurrentPhase == PHASE_ASCENT) {
            xMsg.eType = MSG_GROUND_CMD;
            xMsg.ePhase = eCurrentPhase;
            xMsg.ulSequenceNum = ++ulCmdId;
            xMsg.xCreatedTick = xTaskGetTickCount();
            snprintf(xMsg.cPayload, sizeof(xMsg.cPayload), "Orbit Adjust CMD #%lu", (unsigned long)ulCmdId);
            prvStatGenerated(&xMsg);

            if (xQueueSend(xCommQueue, &xMsg, pdMS_TO_TICKS(100)) != pdPASS) {
                prvStatDropped(&xMsg);
                prvSafePrint("[WARN][TICK %lu] Ground CMD Queue FULL! Dropped #%lu (command never executed)\n",
                    (unsigned long)xTaskGetTickCount(), (unsigned long)ulCmdId);
            }
            vTaskDelay(pdMS_TO_TICKS(xMsg.ePhase == PHASE_ASCENT ? CMD_PERIOD_ASCENT_MS : CMD_PERIOD_ORBIT_MS));
        }
        else {
            vTaskDelay(pdMS_TO_TICKS(CMD_IDLE_MS));
        }
    }
}

static void vEmergencyTask(void* pvParameters) {
    (void)pvParameters;
    uint32_t ulAlertCount = 0;
    CommMessage_t xMsg;
    TickType_t xBefore;
    uint32_t ulBlockMs;

    for (;;) {
        vTaskDelay(pdMS_TO_TICKS(EMG_PERIOD_MS));

        xMsg.eType = MSG_EMERGENCY;
        xMsg.ePhase = eCurrentPhase;
        xMsg.ulSequenceNum = ++ulAlertCount;
        xMsg.xCreatedTick = xTaskGetTickCount();
        snprintf(xMsg.cPayload, sizeof(xMsg.cPayload), "CRITICAL PRESSURE ANOMALY #%lu", (unsigned long)ulAlertCount);
        prvStatGenerated(&xMsg);

        xBefore = xTaskGetTickCount();
        xQueueSendToFront(xCommQueue, &xMsg, portMAX_DELAY);
        ulBlockMs = prvMs(xTaskGetTickCount() - xBefore);

        taskENTER_CRITICAL();
        if (ulBlockMs > xStats[xMsg.ePhase].ulEmgBlockMaxMs) xStats[xMsg.ePhase].ulEmgBlockMaxMs = ulBlockMs;
        taskEXIT_CRITICAL();

        if (ulBlockMs > 0) {
            prvSafePrint("[ALERT][TICK %lu] >>> EMERGENCY TRIGGERED - Emergency task BLOCKED %lu ms on FULL queue <<<\n",
                (unsigned long)xTaskGetTickCount(), (unsigned long)ulBlockMs);
        }
        else {
            prvSafePrint("[ALERT][TICK %lu] >>> EMERGENCY TRIGGERED (Sent to Front of Queue) <<<\n",
                (unsigned long)xTaskGetTickCount());
        }
    }
}

/* Logger & Queue Monitor Task (same as main.c) + MISS / STALE checks */
static void vLoggerTask(void* pvParameters) {
    (void)pvParameters;
    CommMessage_t xMsg;
    UBaseType_t uxBacklog;
    uint32_t ulDelayMs;
    char cBar[QUEUE_LENGTH + 1];

    for (;;) {
        if (xQueueReceive(xCommQueue, &xMsg, portMAX_DELAY) == pdPASS) {
            TickType_t xNow = xTaskGetTickCount();
            MissionPhase_t eNow = eCurrentPhase;
            BaseType_t xMiss, xStale;
            TypeStats_t* pxT;

            uxBacklog = uxQueueMessagesWaiting(xCommQueue);
            ulDelayMs = prvMs(xNow - xMsg.xCreatedTick);
            xMiss = (ulDelayMs > ulDeadlineMs[xMsg.eType]);
            xStale = (xMsg.ePhase != eNow);

            taskENTER_CRITICAL();
            pxT = &xStats[xMsg.ePhase].xType[xMsg.eType];
            pxT->ulProcessed++;
            pxT->ulDelaySum += ulDelayMs;
            if (ulDelayMs > pxT->ulDelayMax) pxT->ulDelayMax = ulDelayMs;
            if (xMiss) pxT->ulMiss++;
            if (xStale) { pxT->ulStale++; xStats[eNow].xLastStaleTick = xNow; }
            if (uxBacklog > xStats[eNow].uxMaxBacklog) xStats[eNow].uxMaxBacklog = uxBacklog;
            taskEXIT_CRITICAL();

            prvBacklogBar(cBar, uxBacklog);
            prvSafePrint("[LOG][Tick:%5lu][Phase:%-11s][Backlog:%2lu %s][Delay:%4lu ms] %-10s | %s%s%s\n",
                (unsigned long)xNow,
                prvGetPhaseName(xMsg.ePhase),
                (unsigned long)uxBacklog, cBar,
                (unsigned long)ulDelayMs,
                prvGetTypeName(xMsg.eType),
                xMsg.cPayload,
                xMiss ? "  <<MISS" : "",
                xStale ? "  <<STALE" : "");

            vTaskDelay(pdMS_TO_TICKS(LOGGER_PROCESS_MS));
        }
    }
}

static void prvPrintReport(void) {
    int p, t;
    uint32_t ulGen = 0, ulProc = 0, ulDrop = 0, ulMiss = 0, ulStale = 0;
    UBaseType_t uxMax = 0;
    uint32_t ulEmgBlock = 0;

    printf("\n================================================================================\n");
    printf(" MISSION COMMUNICATION REPORT - %s\n", ISSUE_MODE ? "STRESS MODE" : "NORMAL MODE (main.c load)");
    printf("================================================================================\n");
    printf(" %-11s %-10s | %4s %4s %4s | %4s %5s | %6s %6s | %5s\n",
        "Phase", "Type", "Gen", "Proc", "Drop", "Miss", "Stale", "AvgDly", "MaxDly", "Limit");
    printf("--------------------------------------------------------------------------------\n");
    for (p = 0; p < PHASE_COUNT; p++) {
        for (t = 0; t < MSG_TYPE_COUNT; t++) {
            TypeStats_t* x = &xStats[p].xType[t];
            if (x->ulGenerated == 0) continue;
            printf(" %-11s %-10s | %4lu %4lu %4lu | %4lu %5lu | %4lums %4lums | %3lums\n",
                prvGetPhaseName((MissionPhase_t)p), prvGetTypeName((MessageType_t)t),
                (unsigned long)x->ulGenerated, (unsigned long)x->ulProcessed, (unsigned long)x->ulDropped,
                (unsigned long)x->ulMiss, (unsigned long)x->ulStale,
                (unsigned long)(x->ulProcessed ? x->ulDelaySum / x->ulProcessed : 0),
                (unsigned long)x->ulDelayMax, (unsigned long)ulDeadlineMs[t]);
            ulGen += x->ulGenerated; ulProc += x->ulProcessed; ulDrop += x->ulDropped;
            ulMiss += x->ulMiss; ulStale += x->ulStale;
        }
    }
    printf("--------------------------------------------------------------------------------\n");
    printf(" %-22s | %4lu %4lu %4lu | %4lu %5lu |\n", "TOTAL",
        (unsigned long)ulGen, (unsigned long)ulProc, (unsigned long)ulDrop, (unsigned long)ulMiss, (unsigned long)ulStale);

    printf("\n %-11s | %11s | %22s | %17s\n", "Phase", "Max backlog", "Old-phase backlog gone", "Emergency blocked");
    printf("--------------------------------------------------------------------------------\n");
    for (p = 0; p < PHASE_COUNT; p++) {
        PhaseStats_t* s = &xStats[p];
        uint32_t ulDrain = (s->xLastStaleTick > s->xStartTick) ? prvMs(s->xLastStaleTick - s->xStartTick) : 0;
        printf(" %-11s | %8lu/%-2d | %15lu ms in | %14lu ms\n", prvGetPhaseName((MissionPhase_t)p),
            (unsigned long)s->uxMaxBacklog, QUEUE_LENGTH, (unsigned long)ulDrain, (unsigned long)s->ulEmgBlockMaxMs);
        if (s->uxMaxBacklog > uxMax) uxMax = s->uxMaxBacklog;
        if (s->ulEmgBlockMaxMs > ulEmgBlock) ulEmgBlock = s->ulEmgBlockMaxMs;
    }
    printf("\n VERDICT\n");
    printf("  [%s] No messages dropped            (%lu dropped)\n", ulDrop ? "FAIL" : " OK ", (unsigned long)ulDrop);
    printf("  [%s] All delays within tolerance    (%lu late)\n", ulMiss ? "FAIL" : " OK ", (unsigned long)ulMiss);
    printf("  [%s] Queue never full               (max %lu/%d)\n", (uxMax >= QUEUE_LENGTH) ? "FAIL" : " OK ",
        (unsigned long)uxMax, QUEUE_LENGTH);
    printf("  [%s] No stale data after phase change (%lu stale)\n", ulStale ? "FAIL" : " OK ", (unsigned long)ulStale);
    printf("  [%s] Emergency task never blocked   (max %lu ms)\n", ulEmgBlock ? "FAIL" : " OK ", (unsigned long)ulEmgBlock);
    printf("\n Gen = created, Proc = processed by logger, Drop = lost on full queue,\n");
    printf(" Miss = delay over limit, Stale = processed after the phase it was created in ended\n");
    printf("================================================================================\n");
    fflush(stdout);
}

int main(void) {
    memset(xStats, 0, sizeof(xStats));
    xPrintMutex = xSemaphoreCreateMutex();
    xCommQueue = xQueueCreate(QUEUE_LENGTH, sizeof(CommMessage_t));
    if (xCommQueue != NULL && xPrintMutex != NULL) {
        xTaskCreate(vMissionControlTask, "MissionCtrl", configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 4, NULL);
        xTaskCreate(vEmergencyTask, "Emergency", configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 4, &xEmergencyHandle);
        xTaskCreate(vTelemetryTask, "Telemetry", configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 2, &xTelemetryHandle);
        xTaskCreate(vCommandTask, "GroundCMD", configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 1, &xCommandHandle);
        xTaskCreate(vLoggerTask, "Logger", configMINIMAL_STACK_SIZE * 2, NULL, tskIDLE_PRIORITY + 2, &xLoggerHandle);

        vTaskStartScheduler();
    }
    for (;;);
    return 0;
}