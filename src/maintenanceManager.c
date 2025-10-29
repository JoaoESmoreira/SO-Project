#include "offload.h"

void maintenance_manager(int EDGE_SERVER_NUMBER) {
    int new_server, count_servers;
    MAINTENANCE_MSG my_msg;

    srand((int) getpid());

    print("[MAIN. MAN.]\tCREATED");

    signal(SIGINT, SIG_IGN);
    signal(SIGTSTP, SIG_IGN);

    pthread_t server_maintenance[EDGE_SERVER_NUMBER];
    int num[EDGE_SERVER_NUMBER];

    //I8C
    for(int i = 0; i < EDGE_SERVER_NUMBER; i++){
        num[i] = i;
    }

    for(int i = 0; i < EDGE_SERVER_NUMBER; i++){
        CHECK(pthread_create(&server_maintenance[i], NULL, thread_server_maintenance, (void *) &num[i]), "ERRO A CRIAR THREAD_SERVER_MAINTENANCE");
    }

    
    while(1){
        sem_post(sem_tasks);
        sem_wait(shm_mutex);
        //choose a server
        new_server = rand() % EDGE_SERVER_NUMBER;
        //print("VERYING IF CAN SHUTDOWN THE SERVER");
        if(shared_mem->server_status[new_server].performance > 0){
            //count how many server are working
            count_servers = 0;
            for(int i = 0; i < EDGE_SERVER_NUMBER; i++){
                if(shared_mem->server_status[i].performance > 0) count_servers++;
            }

            //printf("count = %d\n", count_servers);
            // evaluate if can take the server down
            if(count_servers > 1){
                my_msg.server_num = new_server+1;
                my_msg.msg_number = 0; //to stop
                msgsnd(mqid,&my_msg,sizeof(MAINTENANCE_MSG) - sizeof(long),0);
            }
        }
        sem_post(shm_mutex);

        //choose one server every 1 - 5 seconds
        sleep(rand() % 5 + 1);

       // check if it is time to shutdown 
        sem_wait(flux_mutex);
        if (shared_mem->end == false) {
            //UNLOCK MQLISTENERS
            for(int i = 0; i < EDGE_SERVER_NUMBER; i++) {
                sem_wait(shm_mutex);
                my_msg.server_num = i+1;
                my_msg.msg_number = -1;
                msgsnd(mqid,&my_msg,sizeof(MAINTENANCE_MSG) - sizeof(long),0);
                sem_post(shm_mutex);
                usleep(1);
            }
            sem_post(flux_mutex);
            break;
        }
        sem_post(flux_mutex);
    }

    my_msg.msg_number = -1; //shutdown
    for(int i = 0; i < EDGE_SERVER_NUMBER; i++){
        my_msg.server_num = MAX_SERVERS+i+1;
        msgsnd(mqid,&my_msg,sizeof(MAINTENANCE_MSG) - sizeof(long),0);
        usleep(10);
    }

    for(int i = 0; i < EDGE_SERVER_NUMBER; i++){
        CHECK(pthread_join(server_maintenance[i],  NULL), "ERRO A ESPERAR PELO THREAD_SERVER_MAINTENANCE\n");
    }

    print("[MAIN. MAN.]\tEXIT");
    exit(0);
}

void* thread_server_maintenance(void *args){
    int server_i = *((int *) args);

    char string[1024];

    sprintf(string,"SRV_MAIN.[%d]\tCREATED", server_i);
    print(string);

    MAINTENANCE_MSG received_msg;
    MAINTENANCE_MSG my_msg;

    while(1){
        msgrcv(mqid, &received_msg, sizeof(MAINTENANCE_MSG) - sizeof(long),MAX_SERVERS+server_i+1, 0);
        //sprintf(string, "RESPOSTA RECEIVED by %d", server_i);
        //print(string);
        
        if (received_msg.msg_number == -1) {
            break;
        }
        
        sleep(rand() % 5 + 1);

        my_msg.server_num = server_i+1;
        my_msg.msg_number = 1; //to continue
        msgsnd(mqid,&my_msg,sizeof(MAINTENANCE_MSG) - sizeof(long),0);

    }

    sprintf(string,"SRV_MAIN.[%d]\tEXIT", server_i);
    print(string);
    pthread_exit(NULL);
}