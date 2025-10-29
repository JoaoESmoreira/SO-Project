#include "offload.h"

pthread_mutex_t vcpu_mutex = PTHREAD_MUTEX_INITIALIZER;            //mutex
pthread_cond_t  cond_vcpu1_task = PTHREAD_COND_INITIALIZER;           // Cond var
pthread_cond_t  cond_vcpu2_task = PTHREAD_COND_INITIALIZER;           // Cond var

// server[i]
void edge_server(SERVER server, int server_num, int *fd) {
    char aux[20];

    signal(SIGINT, SIG_IGN);
    signal(SIGTSTP, SIG_IGN);

    sprintf(aux, "%s%d]\tCREATED", "[SERVER_", server_num);
    print(aux);

    sem_wait(shm_mutex);
    shared_mem->server_status[server_num].server_pid = getpid();
    shared_mem->server_status[server_num].performance = shared_mem->state;
    sem_post(shm_mutex);

    pthread_t vCPU1 , vCPU2;

    VCPU_ARG arg_to_send[2];
    arg_to_send[0].capacity = server.process_capacity_1;
    arg_to_send[0].my_server = server_num;
    arg_to_send[0].no = 1;

    arg_to_send[1].capacity = server.process_capacity_2;
    arg_to_send[1].my_server = server_num;
    arg_to_send[1].no = 2;
    //int my_pid = (int) getpid();

    CHECK(pthread_create(&vCPU1, NULL, vCPU, (void *) &arg_to_send[0]), "ERRO A CRIAR VCPU");

    CHECK(pthread_create(&vCPU2, NULL, vCPU, (void *) &arg_to_send[1]), "ERRO A CRIAR VCPU");

    CHECK(pthread_create(&mqL, NULL, mqListener, &server_num), "ERRO A MQLISTENER FOR EDGE SERVER");
    char string[1024];

    while(1){

        if (read(fd[0], string, sizeof(string)) < 0) { printf("erro a ler do unnamed pipe\n"); exit(1); }
        //printf("EDGE_SERVER_%d RECEIVED: %s\n",server_num ,string);

        //PARSE THE INFORMATION
        //ID;INSTRUCTION_NUM;VCPU
        pthread_mutex_lock(&vcpu_mutex);
        sscanf(string, "%d,%d,%d",&task_id[0],&instructions_no[0], &vcpu_to_send[0]);

        task_id[vcpu_to_send[0]] = task_id[0];
        instructions_no[vcpu_to_send[0]] = instructions_no[0];

        if(vcpu_to_send[0] == 1) pthread_cond_signal(&cond_vcpu1_task);
        else if(vcpu_to_send[0] == 2) pthread_cond_signal(&cond_vcpu2_task);

        pthread_mutex_unlock(&vcpu_mutex);


        sem_wait(flux_mutex);
        if (shared_mem->end == false) {
            sem_post(flux_mutex);
            break;
        }
        sem_post(flux_mutex);
    }

    //UNLOCK VCPUS
    sem_post(sem_vcpus);
    sem_post(sem_vcpus);
    pthread_cond_signal(&cond_vcpu1_task);
    pthread_cond_signal(&cond_vcpu2_task);

    // write in log the complete task
    CHECK(pthread_join(mqL, NULL), "ERRO A ESPERAR PELO MQLISTENER");
    CHECK(pthread_join(vCPU1, NULL), "ERRO A ESPERAR PELO vCPU1");
    CHECK(pthread_join(vCPU2, NULL), "ERRO A ESPERAR PELO vCPU1");

    pthread_mutex_destroy(&vcpu_mutex);
    pthread_cond_destroy(&cond_vcpu1_task);
    pthread_cond_destroy(&cond_vcpu2_task);


    sprintf(aux, "%s%d]\tEXIT", "[SERVER_", server_num);
    print(aux);

    exit(0);
}

void* mqListener(void *args){
    int server_i = *((int *) args);
    char string[1024];
    sprintf(string,"MQLISTENER[%d]\tCREATED", server_i);
    print(string);

    MAINTENANCE_MSG received_msg;
    MAINTENANCE_MSG my_msg;


    while(1){
        //WAIT A MAINTENANCE MSG
        msgrcv(mqid, &received_msg, sizeof(MAINTENANCE_MSG) - sizeof(long), server_i+1, 0);

        //SHUTDOWN
        if (received_msg.msg_number == -1) {
            break;
        } else if(received_msg.msg_number == 0){
            sprintf(string, "[SERVER %d]\tGOING TO MAINTENANCE ... WAITING ALL TASKS TO COMPLETE", server_i);
            print(string);
        }

        sem_wait(shm_mutex);
        shared_mem->server_status[server_i].performance = 0;
        sem_post(shm_mutex);

        my_msg.server_num = MAX_SERVERS+server_i+1;
        my_msg.msg_number = 200; //sucess
        msgsnd(mqid,&my_msg,sizeof(MAINTENANCE_MSG) - sizeof(long),0);
        sprintf(string, "[SERVER %d]\tIN MAINTENANCE", server_i);
        print(string);

        sem_wait(stats_mutex);
        shared_mem->stats.maintenances[server_i]++;
        sem_post(stats_mutex);


        msgrcv(mqid, &received_msg, sizeof(MAINTENANCE_MSG) - sizeof(long), server_i+1, 0);

        //SHUTDOWN
        if (received_msg.msg_number == -1) {
            break;
        } else if(received_msg.msg_number == 1){
            sem_post(sem_vcpus);
            sem_post(sem_vcpus);
            sprintf(string, "[SERVER %d]\tMAINTENANCE END IN SERVER", server_i);
            print(string);
        }

        sem_wait(shm_mutex);
        shared_mem->server_status[server_i].performance = 1;
        sem_post(shm_mutex);

    }

    sprintf(string,"MQLISTENER[%d]\tEXIT", server_i);
    print(string);

    pthread_exit(NULL);
}

void* vCPU(void *args) {
    //print("VCPU CREATED");

    VCPU_ARG cpu_arg = *((VCPU_ARG *) args);
    int capacity = cpu_arg.capacity;
    int my_num   = cpu_arg.no;
    int my_server = cpu_arg.my_server;
    char     string[1024];

    sprintf(string, "VCPU[%d][%d]\tCREATED", my_server,my_num);
    print(string);

    while(1){

        sem_wait(flux_mutex);
        if (shared_mem->end == false) {
            sem_post(flux_mutex);
            break;
        }
        sem_post(flux_mutex);

        //sprintf(string,"-----------------------------------VCPU[%d][%d] VERIFYING",my_server, my_num);
        //print(string);
        sem_wait(shm_mutex);
        if(shared_mem->state >= my_num && shared_mem->server_status[my_server].performance){
            sem_post(shm_mutex);

            sem_wait(servers_mutex);
            shared_mem->server_status[my_server].can_receive_task[my_num-1] = 1;
            sem_post(servers_mutex);

            //notify dispatcher
            sem_post(sem_tasks);

            pthread_mutex_lock(&vcpu_mutex);
            if(my_num == 1) pthread_cond_wait(&cond_vcpu1_task, &vcpu_mutex);
            else if(my_num == 2) pthread_cond_wait(&cond_vcpu2_task, &vcpu_mutex);
            sprintf(string,"VCPU[%d][%d]\tRECEIVED TASK %d ",my_server, my_num, task_id[my_num-1]);
            print(string);

            usleep(1000*instructions_no[my_num] / capacity); // 10^3 / 10^6 = 10^-3 = 10^3 * 10^-6 

            sprintf(string,"VCPU[%d][%d]\tTASK %d COMPLETED",my_server, my_num, task_id[my_num-1]);
            print(string);

            sem_wait(stats_mutex);
            shared_mem->stats.server_tasks_completed[my_server]++;
            shared_mem->stats.tasks_done++;
            sem_post(stats_mutex);

            pthread_mutex_unlock(&vcpu_mutex);
        } else{
            //sprintf(string,"VCPU[%d][%d]\tSTATE OR MAINTENANCE ",my_server, my_num);
            //print(string);
            sem_post(shm_mutex);

            sem_wait(servers_mutex);
            shared_mem->server_status[my_server].can_receive_task[my_num-1] = 0;
            sem_post(servers_mutex);

            //sprintf(string,"-----------------------------------VCPU[%d][%d] SAYS HI",my_server, my_num);
            //print(string);
            sem_wait(sem_vcpus);

        }

    }

    sprintf(string, "VCPU[%d][%d]\tEXIT", my_server,my_num);
    print(string);
    pthread_exit(NULL);
}