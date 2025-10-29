
#ifndef offload_H_
#define offload_H_


#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <signal.h>
#include <unistd.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/shm.h>
#include <sys/ipc.h>
#include <sys/stat.h>
#include <sys/msg.h>


// #define DEBUG
#define CHECK(X, ...)       if (X == EXIT_FAILURE) { printf(__VA_ARGS__); exit(EXIT_FAILURE); }
#define CHECK_VOID(X, ...)  if (X == (void *) -1)  { printf(__VA_ARGS__); exit(EXIT_FAILURE); }
#define CHECK_SEM(X, ...)   if (X == SEM_FAILED)   { printf(__VA_ARGS__); exit(EXIT_FAILURE); }
#define READING(X,Y,Z, ...) if (X != 2 && Y != Z)  { printf(__VA_ARGS__); exit(EXIT_FAILURE); }
#define TM                  struct tm

#define DEBUG
#define HIGH_PERFORMANCE 2
#define NORMAL           1
#define STOPPED          0
#define MAX_SERVERS      20
#define LEN_SERVER_NAME  100
#define PIPE_NAME        "TASK_PIPE"
#define SIGACTION_       struct sigaction;


typedef struct _SERVER {
    char name[LEN_SERVER_NAME];
    int  process_capacity_1;
    int  process_capacity_2;
} SERVER;


typedef struct _SERVER_STATUS{
    pid_t  server_pid;
    SERVER server;
    bool   can_receive_task[2];
    int    performance;
} SERVER_STATUS;


typedef struct _TASK {
    int id;
    int instruction_no;
    int validity;
    int time;
    long priority;
} TASK;

typedef struct _STATS {
    int server_tasks_completed[MAX_SERVERS];
    int min_time_in_queue;
    int pos_time;
    int total_time_in_queue;
    int maintenances[MAX_SERVERS];
    int tasks_dropped;
    int tasks_done;
} STATS;

typedef struct _MEM {
    int             state;                                  // 0 -> stop, 1 -> normal, 2-> hight
    int             QUEUE_POS;                              // max len of queue 
    int             NUM_TASKS;                              // Number of tasks currently on Task queue
    int             NUM_SERVER;//SERVER MUTEX
    bool            end;
    int             MAX_WAIT;
    pid_t           sys_man_pid, task_manager_pid , monitor_pid, maintenance_manager_pid;
    SERVER_STATUS   server_status[MAX_SERVERS];
    STATS           stats;
} MEM;


typedef struct _MAINTENANCE_MSG {
    long server_num;  // Message type 
    int  msg_number;  // Payload - 0 to stop 1 to proceed , -1 to get out
} MAINTENANCE_MSG;

typedef struct _VCPU_ARG {
    int capacity;
    int my_server;
    int no;
} VCPU_ARG;


/* Global variables */

int       shmid;                                                    // Shared memory
MEM      *shared_mem;                                            
FILE     *log_app;                                                  // file
sem_t    *log_mutex;                                                // posix binary semaphores
sem_t    *shm_mutex;
sem_t    *flux_mutex;
sem_t    *servers_mutex;
sem_t    *sem_tasks;
sem_t    *sem_monitor;
sem_t    *sem_vcpus;
sem_t    *stats_mutex;
sem_t    *sem_state;
//sem_t    *queue_mutex;
pthread_t scheduler_t, dispatcher_t, mqL;                           // threads
pid_t     task_manager_pid , monitor_pid, maintenance_manager_pid;  // Processes PIDs
int       mqid;                                                     // Message queue ID
int       fd_named_pipe;                                            // pipes
int       unnamed_pipe[MAX_SERVERS][2];
int       instructions_no[3];
int       task_id[3];
int       vcpu_to_send[3];
bool       maintenance;                                             //checks if is in maintenance



FILE* valida (int argc , char *argv[]);
void  task_manager(SERVER *, int, int);
void  edge_server(SERVER   , int, int *);
void* mqListener();
void* vCPU(void *);
void* scheduler();
void* dispatcher();
void  monitor();
void  maintenance_manager();
void* thread_server_maintenance();
void  read_config_file1(FILE *, int *, int *, int *);
void  read_config_file2(FILE *, int  , SERVER *);
void  print(const char *);
void  shutdown();
void  stats();
void  clean_resources();

#endif
