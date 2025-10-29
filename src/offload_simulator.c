//RUN WITH ./offload_simulator configFile.txt
#include "offload.h"

// system manager
int main(int argc , char *argv[]){
    sigset_t all_signals;

    sigfillset(&all_signals);
    sigdelset(&all_signals, SIGINT);
    sigdelset(&all_signals, SIGTSTP);
    sigprocmask(SIG_SETMASK, &all_signals, NULL);

    int    QUEUE_POS, MAX_WAIT, EDGE_SERVER_NUMBER;
    FILE  *file = valida(argc, argv);

    unlink(PIPE_NAME);
    msgctl(mqid, IPC_RMID, NULL);
    shmdt(shared_mem);
    shmctl(shmid, IPC_RMID, NULL);

    log_app = fopen("log.txt", "w");
    if (log_app == NULL) exit(EXIT_FAILURE);

    // read config file
    read_config_file1(file, &QUEUE_POS, &MAX_WAIT, &EDGE_SERVER_NUMBER);
    SERVER servers[EDGE_SERVER_NUMBER];
    read_config_file2(file, EDGE_SERVER_NUMBER, servers);

    //close config file
    fclose(file);


    // shared memory
    CHECK((shmid = shmget(IPC_PRIVATE, sizeof(MEM), IPC_CREAT|0777)), "ERRO NO SHMGET\n");
    CHECK_VOID((shared_mem = (MEM *) shmat(shmid, NULL, 0)), "ERRO NO SHMAT\n");

    //semaphore for log
    sem_unlink("LOG_MUTEX");
	CHECK_SEM((log_mutex = sem_open("LOG_MUTEX", O_CREAT | O_EXCL, 0777,1)), "semget() error\n");

    //semaphore for shared memory
    sem_unlink("SHM_MUTEX");
	CHECK_SEM((shm_mutex = sem_open("SHM_MUTEX", O_CREAT | O_EXCL, 0777,1)), "semget() error\n");

    sem_unlink("SERVERS_MUTEX");
	CHECK_SEM((servers_mutex = sem_open("SERVERS_MUTEX", O_CREAT | O_EXCL, 0777,1)), "semget() error\n");

    // semaphore to control the clean time
    sem_unlink("FLUX_MUTEX");
	CHECK_SEM((flux_mutex = sem_open("FLUX_MUTEX", O_CREAT | O_EXCL, 0777,1)), "semget() error\n");

    sem_unlink("SEM_TASKS");
	CHECK_SEM((sem_tasks = sem_open("SEM_TASKS", O_CREAT | O_EXCL, 0777,1)), "semget() error\n");
    sem_wait(sem_tasks); //initializes with 0

    sem_unlink("SEM_MONITOR");
	CHECK_SEM((sem_monitor = sem_open("SEM_MONITOR", O_CREAT | O_EXCL, 0777,1)), "semget() error\n");
    sem_wait(sem_monitor); //initializes with 0

    sem_unlink("SEM_VCPUS");
	CHECK_SEM((sem_vcpus = sem_open("SEM_VCPUS", O_CREAT | O_EXCL, 0777,1)), "semget() error\n");
    sem_wait(sem_vcpus); //initializes with 0
    
    sem_unlink("STATS_MUTEX");
	CHECK_SEM((stats_mutex = sem_open("STATS_MUTEX", O_CREAT | O_EXCL, 0777,1)), "semget() error\n");

    sem_unlink("SEM_STATE");
	CHECK_SEM((sem_state = sem_open("SEM_STATE", O_CREAT | O_EXCL, 0777,1)), "semget() error\n");

    // semaphore to task queue PRECISO DE MUDAR PARA PTHREAD PARA USAR A COND VAR
    //sem_unlink("QUEUE_MUTEX");
	//CHECK_SEM((queue_mutex = sem_open("QUEUE_MUTEX", O_CREAT | O_EXCL, 0777,1)), "semget() error\n");

    print("OFFLOAD SIMULATOR STARTING\n");

    // initializations in shared memory
    shared_mem->QUEUE_POS  = QUEUE_POS;
    shared_mem->MAX_WAIT   = MAX_WAIT;
    shared_mem->state      = 1;
    shared_mem->end        = true;
    shared_mem->NUM_TASKS  = 0;
    shared_mem->NUM_SERVER = EDGE_SERVER_NUMBER;    
    
    for(int i = 0; i < MAX_SERVERS; i++){
        shared_mem->server_status[i].performance = 0;

        shared_mem->server_status[i].server_pid = -1;
        shared_mem->stats.maintenances[i] = 0;
        shared_mem->stats.server_tasks_completed[i] = 0;
    }
    shared_mem->stats.tasks_dropped = 0;
    shared_mem->stats.min_time_in_queue = 0;
    shared_mem->stats.total_time_in_queue = 0;
    shared_mem->stats.pos_time = 0;

    // named pipe
    if (mkfifo(PIPE_NAME, O_CREAT | O_EXCL | 0777) != 0) {
        perror("ERRO NO NAMED PIPE\n");
        exit(EXIT_FAILURE);
    }

    CHECK((fd_named_pipe = open(PIPE_NAME, O_RDWR)), "ERRO A ABRIR NAMED PIPE\n");

    //message queue
    CHECK((mqid = msgget(IPC_PRIVATE, IPC_CREAT|0777)), "ERRO A CRIAR MESSAGE QUEUE\n");


    // generate Monitor process [Mo];
    CHECK((monitor_pid = fork()), "ERRO NO FORK DO MONITOR");
    if (monitor_pid == 0) {
        monitor();
        exit(EXIT_SUCCESS);
    }

    // generate Task Manager process [TM] ; 
    CHECK((task_manager_pid = fork()), "ERRO NO FORK DO TASK MANAGER\n");
    if (task_manager_pid == 0) {
        task_manager(servers, EDGE_SERVER_NUMBER, QUEUE_POS);
        exit(EXIT_SUCCESS);
    }

    // generate Maintenance Manager process [MM];
    CHECK((maintenance_manager_pid = fork()), "ERRO NO FORK DO MAINTENANCE MANAGER");
    if (maintenance_manager_pid == 0) {
        maintenance_manager(EDGE_SERVER_NUMBER);
        exit(EXIT_SUCCESS);
    }

    struct sigaction sa;
    sa.sa_handler = &shutdown;
    sa.sa_flags = SA_RESTART;

    struct sigaction sa2;
    sa2.sa_handler = &stats;
    sa2.sa_flags = SA_RESTART;

    sigaction(SIGTSTP, &sa2, NULL);
    sigaction(SIGINT, &sa, NULL);

    while(wait(NULL) != -1) {}
    stats();
    print("END PROGRAM");

    clean_resources();

    exit(EXIT_SUCCESS);
}
