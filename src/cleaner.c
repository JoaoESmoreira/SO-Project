#include "offload.h"


void clean_resources(){
    shmdt(shared_mem);

    shmctl(shmid, IPC_RMID, NULL);
    msgctl(mqid, IPC_RMID, NULL);

    fclose(log_app);

    close(fd_named_pipe);

    sem_close(log_mutex);
    sem_close(shm_mutex);
    sem_close(servers_mutex);
    sem_close(flux_mutex);
    sem_close(sem_tasks);
    sem_close(sem_monitor);
    sem_close(sem_vcpus);
    sem_close(stats_mutex);
    sem_close(sem_state);
	sem_unlink("LOG_MUTEX");
	sem_unlink("SHM_MUTEX");
    sem_unlink("SERVERS_MUTEX");
    sem_unlink("FLUX_MUTEX");
    sem_unlink("SEM_TASKS");
    sem_unlink("SEM_MONITOR");
    sem_unlink("SEM_VCPUS");
    sem_unlink("STATS_MUTEX");
    sem_unlink("SEM_STATE");

}

void shutdown() {
    sem_wait(flux_mutex);
    shared_mem->end = false;
    print("SERVER IS GOING TO SHUTDOWN... WAITING FOR ALL TASKS TO COMPLETE");
    sem_post(flux_mutex);

    //UNLOCK TASK MANAGER
    write(fd_named_pipe, "bye", sizeof("bye"));
}

void stats() {
    char string[1024];

    sem_wait(stats_mutex);
    print("\t\t\tSTATS\n");
    sprintf(string,"OFFLOAD SIMULATOR EXECUTED %d TASKS",shared_mem->stats.tasks_done);
    print(string);

    sprintf(string,"OFFLOAD SIMULATOR DROPPED %d TASKS",shared_mem->stats.tasks_dropped);
    print(string);

    if(shared_mem->stats.pos_time != 0){
        sprintf(string,"OFFLOAD SIMULATOR MEAN TIME IN QUEUE IS %d",shared_mem->stats.total_time_in_queue/shared_mem->stats.pos_time);
        print(string);
    }

    for(int i = 0; i < shared_mem->NUM_SERVER; i++){
        sprintf(string, "SERVER %d COMPLETED %d TASKS AND %d MAINTENANCES", i,
          shared_mem->stats.server_tasks_completed[i], shared_mem->stats.maintenances[i]);
        print(string);
    }
    print(" ");
    sem_post(stats_mutex);
}
