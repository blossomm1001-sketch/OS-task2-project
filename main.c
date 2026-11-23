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
/* 1. MISSION PHASES & MESSAGE DEFINITIONS                   */
/*-----------------------------------------------------------*/
typedef enum {
    PHASE_PRE_MISSION = 0,
    PHASE_LAUNCH,
    PHASE_ASCENT,
    PHASE_ORBIT_INSERTION
} MissionPhase_t;

typedef enum {
    MSG_TELEMETRY = 0,
    MSG_GROUND_CMD,
    MSG_EMERGENCY
} MessageType_t;

typedef struct {
    MessageType_t eType;
    MissionPhase_t ePhase;
    uint32_t ulSequenceNum;
    TickType_t xCreatedTick;
    char cPayload[48];
} CommMessage_t;

/*-----------------------------------------------------------*/
/* 2. GLOBAL HANDLES & SHARED STATE                          */
/*-----------------------------------------------------------*/
static QueueHandle_t xCommQueue = NULL;
static SemaphoreHandle_t xPrintMutex = NULL;

static TaskHandle_t xTelemetryHandle = NULL;
static TaskHandle_t xCommandHandle = NULL;
static TaskHandle_t xEmergencyHandle = NULL;
static TaskHandle_t xLoggerHandle = NULL;

static volatile MissionPhase_t eCurrentPhase = PHASE_PRE_MISSION;
static volatile uint32_t ulDroppedMessages = 0;

/*-----------------------------------------------------------*/
/* 3. HELPER FUNCTIONS                                       */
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

/*-----------------------------------------------------------*/
/* 4. TASK DEFINITIONS                                       */
/*-----------------------------------------------------------*/

/* Mission Phase Controller: Dynamically changes priorities & cycles */
static void vMissionControlTask(void* pvParameters) {
    (void)pvParameters;

    /* Stage 0: Pre-Mission */
    eCurrentPhase = PHASE_PRE_MISSION;
    prvSafePrint("\n[TICK %lu] === PHASE CHANGE: PRE-MISSION (Emergency Standby) ===\n", xTaskGetTickCount());
    vTaskPrioritySet(xTelemetryHandle, tskIDLE_PRIORITY + 1);
    vTaskPrioritySet(xCommandHandle, tskIDLE_PRIORITY + 1);
    vTaskDelay(pdMS_TO_TICKS(2000));

    /* Stage 1: Launch Phase -> High-frequency, high-priority Telemetry */
    eCurrentPhase = PHASE_LAUNCH;
    prvSafePrint("\n[TICK %lu] === PHASE CHANGE: LAUNCH (Telemetry Priority UP) ===\n", xTaskGetTickCount());
    vTaskPrioritySet(xTelemetryHandle, tskIDLE_PRIORITY + 3);
    vTaskPrioritySet(xCommandHandle, tskIDLE_PRIORITY + 1);
    vTaskDelay(pdMS_TO_TICKS(4000));

    /* Stage 2: Ascent Phase -> Heavy load to test queue backlog */
    eCurrentPhase = PHASE_ASCENT;
    prvSafePrint("\n[TICK %lu] === PHASE CHANGE: ASCENT (Max Telemetry Load) ===\n", xTaskGetTickCount());
    vTaskPrioritySet(xTelemetryHandle, tskIDLE_PRIORITY + 3);
    vTaskPrioritySet(xCommandHandle, tskIDLE_PRIORITY + 2);
    vTaskDelay(pdMS_TO_TICKS(4000));

    /* Stage 3: Orbit Insertion -> Ground Commands become top priority, Telemetry slows down */
    eCurrentPhase = PHASE_ORBIT_INSERTION;
    prvSafePrint("\n[TICK %lu] === PHASE CHANGE: ORBIT INSERTION (Ground CMD Priority UP) ===\n", xTaskGetTickCount());
    vTaskPrioritySet(xTelemetryHandle, tskIDLE_PRIORITY + 1);
    vTaskPrioritySet(xCommandHandle, tskIDLE_PRIORITY + 3);
    vTaskDelay(pdMS_TO_TICKS(5000));

    prvSafePrint("\n[TICK %lu] === MISSION SIMULATION COMPLETE | Total Dropped Msgs: %lu ===\n",
        xTaskGetTickCount(), ulDroppedMessages);
    vTaskSuspend(NULL);
}

/* Telemetry Task: Adjusts execution frequency based on phase */
static void vTelemetryTask(void* pvParameters) {
    (void)pvParameters;
    uint32_t ulSeq = 0;
    CommMessage_t xMsg;
    TickType_t xCycleDelay;

    for (;;) {
        if (eCurrentPhase == PHASE_LAUNCH || eCurrentPhase == PHASE_ASCENT) {
            xCycleDelay = pdMS_TO_TICKS(250);
        }
        else if (eCurrentPhase == PHASE_ORBIT_INSERTION) {
            xCycleDelay = pdMS_TO_TICKS(1000);
        }
        else {
            xCycleDelay = pdMS_TO_TICKS(1500);
        }

        xMsg.eType = MSG_TELEMETRY;
        xMsg.ePhase = eCurrentPhase;
        xMsg.ulSequenceNum = ++ulSeq;
        xMsg.xCreatedTick = xTaskGetTickCount();
        snprintf(xMsg.cPayload, sizeof(xMsg.cPayload), "Alt/Vel Telemetry #%lu", ulSeq);

        if (xQueueSend(xCommQueue, &xMsg, pdMS_TO_TICKS(50)) != pdPASS) {
            ulDroppedMessages++;
            prvSafePrint("[WARN][TICK %lu] Telemetry Queue FULL! Dropped #%lu\n", xTaskGetTickCount(), ulSeq);
        }

        vTaskDelay(xCycleDelay);
    }
}

/* Ground Command Task: Active mainly in Orbit Insertion */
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
            snprintf(xMsg.cPayload, sizeof(xMsg.cPayload), "Orbit Adjust CMD #%lu", ulCmdId);

            if (xQueueSend(xCommQueue, &xMsg, pdMS_TO_TICKS(100)) != pdPASS) {
                ulDroppedMessages++;
                prvSafePrint("[WARN][TICK %lu] Ground CMD Queue FULL! Dropped #%lu\n", xTaskGetTickCount(), ulCmdId);
            }
            vTaskDelay(pdMS_TO_TICKS(600));
        }
        else {
            vTaskDelay(pdMS_TO_TICKS(500));
        }
    }
}

/* Emergency Handling Task: Highest Priority, Preempts immediately */
static void vEmergencyTask(void* pvParameters) {
    (void)pvParameters;
    uint32_t ulAlertCount = 0;
    CommMessage_t xMsg;

    for (;;) {
        vTaskDelay(pdMS_TO_TICKS(4500));

        xMsg.eType = MSG_EMERGENCY;
        xMsg.ePhase = eCurrentPhase;
        xMsg.ulSequenceNum = ++ulAlertCount;
        xMsg.xCreatedTick = xTaskGetTickCount();
        snprintf(xMsg.cPayload, sizeof(xMsg.cPayload), "CRITICAL PRESSURE ANOMALY #%lu", ulAlertCount);

        xQueueSendToFront(xCommQueue, &xMsg, portMAX_DELAY);
        prvSafePrint("[ALERT][TICK %lu] >>> EMERGENCY TRIGGERED (Sent to Front of Queue) <<<\n", xTaskGetTickCount());
    }
}

/* Logger & Queue Monitor Task: Measures backlog & processing delay */
static void vLoggerTask(void* pvParameters) {
    (void)pvParameters;
    CommMessage_t xReceivedMsg;
    UBaseType_t uxBacklog;
    TickType_t xDelayTicks;

    for (;;) {
        if (xQueueReceive(xCommQueue, &xReceivedMsg, portMAX_DELAY) == pdPASS) {
            uxBacklog = uxQueueMessagesWaiting(xCommQueue);
            xDelayTicks = xTaskGetTickCount() - xReceivedMsg.xCreatedTick;

            const char* pcTypeStr = (xReceivedMsg.eType == MSG_EMERGENCY) ? "EMERGENCY" :
                (xReceivedMsg.eType == MSG_GROUND_CMD) ? "GROUND_CMD" : "TELEMETRY";

            prvSafePrint("[LOG][Tick:%5lu][Phase:%-11s][Backlog:%2lu][Delay:%3lu ms] %-10s | %s\n",
                xTaskGetTickCount(),
                prvGetPhaseName(xReceivedMsg.ePhase),
                (unsigned long)uxBacklog,
                (unsigned long)(xDelayTicks * portTICK_PERIOD_MS),
                pcTypeStr,
                xReceivedMsg.cPayload);

            vTaskDelay(pdMS_TO_TICKS(150));
        }
    }
}

/*-----------------------------------------------------------*/
/* 5. MAIN ENTRY POINT                                       */
/*-----------------------------------------------------------*/
int main(void) {
    xPrintMutex = xSemaphoreCreateMutex();
    xCommQueue = xQueueCreate(10, sizeof(CommMessage_t));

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