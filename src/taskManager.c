#include "offload.h"

pthread_mutex_t queue_mutex = PTHREAD_MUTEX_INITIALIZER;            //mutex
pthread_cond_t  cond_new_task = PTHREAD_COND_INITIALIZER;           // Cond var
int       TASK_AI = 10000;                                          // auto increment


void task_manager(SERVER *servers, int EDGE_SERVER_NUMBER, int QUEUE_POS) {
    print("[TASK MANAGER]\tCREATED");

    signal(SIGINT, SIG_IGN);
    signal(SIGTSTP, SIG_IGN);

    TASK task_queue[QUEUE_POS];

    for(int i = 0; i < QUEUE_POS; i++){
        task_queue[i].id = -1;
    }

    for (int i = 0; i < EDGE_SERVER_NUMBER; ++i) {
        if (pipe(unnamed_pipe[i]) < 0) { printf("ERROR PIPES\n"); exit(1); }
    }


    for(int i = 0; i < EDGE_SERVER_NUMBER; i++) {
        sem_wait(shm_mutex);

        CHECK((shared_mem->server_status[i].server_pid = fork()), "ERRO A CRIAR EDGE SERVER");
        if (shared_mem->server_status[i].server_pid == 0) {
            edge_server(servers[i], i, unnamed_pipe[i]);
            exit(EXIT_SUCCESS);
        }

        sem_post(shm_mutex);
    }
    

    // create scheduler and dispatcher threads
    CHECK(pthread_create(&scheduler_t,  NULL, scheduler,  (void*) task_queue), "ERRO A CRIAR SCHEDULER\n");
    CHECK(pthread_create(&dispatcher_t, NULL, dispatcher, (void*) task_queue), "ERRO A CRIAR DISPATCHER\n");


    char string[1024] = "recebi";
    for (int i = 0; i < EDGE_SERVER_NUMBER; ++i) {
        if (write(unnamed_pipe[i][1], string, sizeof(string)) < 0) { printf("Erro a escrever no unnamed pipe\n"); exit(1); }
    }

    int pos = 0;

    while (1) {

        bzero(string, 100);
        CHECK(read(fd_named_pipe, string, sizeof(string)), "ERRO A LER\n");

        if (strcmp(string, "EXIT\n") != 0 && strcmp(string, "STATS\n") != 0 && strcmp(string, "bye") != 0) {
            sem_wait(shm_mutex);
            if (shared_mem->NUM_TASKS == QUEUE_POS) {
                sem_wait(stats_mutex);
                shared_mem->stats.tasks_dropped++;
                sem_post(stats_mutex);
                print("[TASK MANAGER]\tTASK QUEUE IS FULL: TASK DROPPED");
            } else {
                
                for(pos = 0; pos < QUEUE_POS; pos++)
                    if(task_queue[pos].id == -1)
                        break;

                pthread_mutex_lock(&queue_mutex);
                sscanf(string, "%d,%d,%d", &task_queue[pos].id, &task_queue[pos].instruction_no, &task_queue[pos].validity);
                task_queue[pos].id+= TASK_AI;
                TASK_AI+=10000;
                task_queue[pos].time = time(NULL); //segundo a que chegou
                shared_mem->NUM_TASKS++; 
                sem_post(sem_monitor);
                sem_post(sem_tasks);
                pthread_mutex_unlock(&queue_mutex);
                pthread_cond_signal(&cond_new_task);

                sprintf(string, "[TASK MANAGER]\tRECEIVED TASK %d... WAITING IN QUEUE", task_queue[pos].id);
                print(string);
            }
            sem_post(shm_mutex);
        } else if (strcmp(string, "STATS\n") == 0) {
            kill(getppid(), SIGTSTP);
        } else if (strcmp(string, "EXIT\n") == 0) {
            kill(getppid(), SIGINT);
        }

        sem_wait(flux_mutex);
        if (shared_mem->end == false) {
            sem_post(flux_mutex);

            //UNLOCK SCHEDULER
            pthread_cond_broadcast(&cond_new_task);
            pthread_mutex_unlock(&queue_mutex);

            //UNLOCK DISPATCHER
            sem_post(sem_tasks);

            //UNLOCK MONITOR
            sem_post(sem_monitor);
            break;
        }
        sem_post(flux_mutex);
    }

    // wait thread scheduler and dispatcher
    CHECK(pthread_join(scheduler_t,  NULL), "ERRO A ESPERAR PELO SCHEDULER\n");
    CHECK(pthread_join(dispatcher_t, NULL), "ERRO A ESPERAR PELO DISPATCHER\n");

    // wait edge servers
    while(wait(NULL) != -1) {}


    close(fd_named_pipe);
    for (int i = 0; i < EDGE_SERVER_NUMBER; ++i) {
        close(unnamed_pipe[i][0]);
        close(unnamed_pipe[i][1]);
    }

    pthread_mutex_destroy(&queue_mutex);
    pthread_cond_destroy(&cond_new_task);
    
    print("[TASK MANAGER]\tEXIT");
    exit(0);
}

void* scheduler(void* args) {
    TASK* task_queue = (TASK*) args;
    char string[1024];

    print("[SCHEDULER]\tCREATED");

    while(1){
        pthread_mutex_lock(&queue_mutex);
        pthread_cond_wait(&cond_new_task, &queue_mutex);
        //print("ANALISANDO...");
        for(int i = 0; i < shared_mem-> QUEUE_POS; i++){
            if(task_queue[i].id >= 0){
                task_queue[i].priority = (((task_queue[i].validity + task_queue[i].time) - time(NULL)) * 1000) - task_queue[i].instruction_no;

                if (task_queue[i].priority + task_queue[i].instruction_no <= 0){
                    sem_wait(stats_mutex);
                    shared_mem->stats.tasks_dropped++;
                    sem_post(stats_mutex);
                    sprintf(string,"[SCHEDULER]\tTASK %d DROPPED", task_queue[i].id );
                    task_queue[i].id = -1; // -1 is dropped
                    print(string);
                }

            }

        }
        pthread_mutex_unlock(&queue_mutex);

        sem_wait(flux_mutex);
        if (shared_mem->end == false) {
            sem_post(flux_mutex);
            break;
        }
        sem_post(flux_mutex);
    }

    print("[SCHEDULER]\tEXIT");

    pthread_exit(NULL);
}

void* dispatcher(void *args) {
    TASK* task_queue = (TASK*) args;
    int pos_task = -1, time_in_queue;
    char string[1024];
    bool flag_task_sent = false;

    print("[DISPATCHER]\tCREATED");

    while(1){
        sem_wait(sem_tasks);
        //print("-------------DISPATCHER");
        pthread_mutex_lock(&queue_mutex);
        pos_task = -1;
        for(int i = 0; i < shared_mem-> QUEUE_POS; i++){
            if(task_queue[i].id >= 0){
                if(pos_task == -1 || task_queue[i].priority < task_queue[pos_task].priority){
                    if (task_queue[i].priority + task_queue[i].instruction_no <= 0){
                        sem_wait(stats_mutex);
                        shared_mem->stats.tasks_dropped++;
                        sem_post(stats_mutex);
                        sprintf(string,"[DISPATCHER]\tTASK %d DROPPED", task_queue[i].id );
                        task_queue[i].id = -1; // -1 is dropped
                        print(string);
                    }else{
                        pos_task = i;
                    } 
                }
            }
        }
        if(pos_task >= 0){
            flag_task_sent = false;
            //printf("----- REMOVING TASK %i\n", task_queue[pos_task].id);

            sem_wait(servers_mutex);
            //for server
            for(int i = 0; i < shared_mem->NUM_SERVER; i++){
                sem_post(sem_vcpus);
                if(!flag_task_sent){
                    //printf("analising server %d\n", i);
                    //for vcpu
                    for(int j = 0; j < 2; j++){
                        if(!flag_task_sent){
                            //printf("analising vcpu %d\n", j);
                            //printf("%d\n", shared_mem->server_status[i].can_receive_task[j]);
                            if(shared_mem->server_status[i].can_receive_task[j]){
                                //send task
                                //ID;INSTRUCTION_NUM;VCPU
                                sprintf(string,"%d,%d,%d",task_queue[pos_task].id,task_queue[pos_task].instruction_no,j+1);
                               // printf("----- SENDING TO SERVER %d VCPU %d\n", i, j+1);
                                if (write(unnamed_pipe[i][1], string, sizeof(string)) < 0) { printf("Erro a escrever no unnamed pipe\n"); exit(1); }
                                time_in_queue = time(NULL) - task_queue[pos_task].time;

                                //remove it
                                task_queue[pos_task].id = -1;

                                //stats time
                                sem_wait(stats_mutex);
                                shared_mem->stats.total_time_in_queue += 1;
                                shared_mem->stats.pos_time++;
                                if(time_in_queue < shared_mem->stats.min_time_in_queue || shared_mem->stats.min_time_in_queue < 1) shared_mem->stats.min_time_in_queue = time_in_queue;
                                sem_post(stats_mutex);

                                sem_wait(shm_mutex);
                                shared_mem->NUM_TASKS--;
                                sem_post(sem_monitor);
                                sem_post(shm_mutex);

                                shared_mem->server_status[i].can_receive_task[j] = 0;

                                flag_task_sent = true;
                            }
                        }
                    }
                }

            }
            sem_post(servers_mutex);
        }
        pthread_mutex_unlock(&queue_mutex);

        
        sem_wait(flux_mutex);
        if (shared_mem->end == false) {
            sem_post(flux_mutex);

            //UNLOCK SCHEDULER
            pthread_cond_broadcast(&cond_new_task);


            //UNLOCK SERVERS
            strcpy(string, "-1,0,0");
            sem_wait(servers_mutex);
            for (int i = 0; i < 3; ++i) {
                if (write(unnamed_pipe[i][1], string, sizeof(string)) < 0) { printf("Erro a escrever no unnamed pipe\n"); exit(1); }
            }
            sem_post(servers_mutex);

            break;
        }
        sem_post(flux_mutex);

        //sem_post(sem_tasks);
    }

    print("[DISPATCHER]\tEXIT");

    pthread_exit(NULL);
}

void monitor() {
    print("[MONITOR]\tCREATED");

    signal(SIGINT, SIG_IGN);
    signal(SIGTSTP, SIG_IGN);

    // NEEDS MAX WAIT

    int lower_bound = 0.2 * shared_mem->QUEUE_POS;
    int upper_bound = 0.8 * shared_mem->QUEUE_POS;

    while (1) {
        sem_wait(sem_monitor);

        sem_wait(shm_mutex);
        sem_wait(stats_mutex);

        //printf("VERIFYING STATE -  NUM TASKS = %d / %d\n%d\n", shared_mem->NUM_TASKS, shared_mem->QUEUE_POS,shared_mem->stats.min_time_in_queue);

        if (shared_mem->state == 1 && shared_mem->NUM_TASKS >= upper_bound && shared_mem->stats.min_time_in_queue > shared_mem->MAX_WAIT) {
            print("[MONITOR]\tOFFLOAD SIMULATOR IS ON HIGH PERFORMANCE");
            shared_mem->state = 2;
        }

        if (shared_mem->state == 2 && shared_mem->NUM_TASKS <= lower_bound) {
            print("[MONITOR]\tOFFLOAD SIMULATOR IS ON NORMAL PERFORMANCE");
            shared_mem->state = 1;
            shared_mem->stats.min_time_in_queue = 0;
        }
        sem_post(stats_mutex);
        sem_post(shm_mutex);


        sem_wait(flux_mutex);
        if (shared_mem->end == false) {
            sem_post(flux_mutex);
            break;
        }
        sem_post(flux_mutex);
    }

    print("[MONITOR]\tEXIT");
    exit(0);
}