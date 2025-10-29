#include "offload.h"


/* 
 *      read all config file
 *      check the arguments of main function
*/




// read the first three parameters of config file, stores the respective atributes and tell if everything is ok
void read_config_file1(FILE *file, int *queue_pos, int *max_wait, int *edge_server_number) {
    int  input;
    char final;

    input = fscanf(file, "%d%c", queue_pos, &final);
    READING(input, final, '\n', "Error in the first line of config file\n");

    input = fscanf(file, "%d%c", max_wait, &final);
    READING(input, final, '\n', "Error in the second line of config file\n");

    input = fscanf(file, "%d%c", edge_server_number, &final);
    READING(input, final, '\n', "Error in the third line of config file\n");

    // verify edge server number
    if (*edge_server_number < 2 || *edge_server_number > 20) {
        printf("Number of servers invalid\n");
        exit(EXIT_FAILURE);
    }
}

// read the edge servers configs and tell if everything is ok
void read_config_file2(FILE *file, int edge_server_number, SERVER *servers) {
    int  input;
    char final;

    for (int i = 0; i < edge_server_number; ++i) {
        input = fscanf(file, "%100[^,]%c", servers[i].name, &final);
        READING(input, final, ',', "Error in the %d line of edge server on config file\n", i + 1);
        
        input = fscanf(file, "%d%c", &servers[i].process_capacity_1, &final);
        READING(input, final, ',', "Error in the %d line of edge server on config file\n", i + 1);

        input = fscanf(file, "%d%c", &servers[i].process_capacity_2, &final);
        READING(input, final, '\n', "Error in the %d line of edge server on config file\n", i + 1);
    }
}

// print in application log the current time and the respective message
void print (const char *string) {
    time_t result    = time(NULL);
    TM *current_time = localtime(&result);

    //log semaphore wait
    sem_wait(log_mutex);

    printf("%02d:%02d:%02d %s\n", current_time->tm_hour, current_time->tm_min, current_time->tm_sec, string);
    fprintf(log_app, "%02d:%02d:%02d %s\n", current_time->tm_hour, current_time->tm_min, current_time->tm_sec, string);
    fflush(log_app);
    //fflush(stdout);

    //log semaphore post
    sem_post(log_mutex);
}

// this function check if was passed the right file.
// in case of sucess return your stream
FILE* valida (int argc , char *argv[]) {
    if(argc != 2){
        printf("número de argumentos inválido\n");
        exit(EXIT_FAILURE);
    }
    if (strcmp(&argv[1][strlen(argv[1])-3], "txt") != 0) {
        printf("Tipo de ficheiro invalido\n");
        exit(EXIT_FAILURE);
    }
    FILE *file = fopen(argv[1], "r");
    if (file == NULL) {
        printf("Erro a abrir o ficheiro\n");
        exit(EXIT_FAILURE);
    }
    return file;
}
