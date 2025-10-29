#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>


#define CHECK(X, ...)       if (X == EXIT_FAILURE) { printf(__VA_ARGS__); exit(EXIT_FAILURE); }

#define PIPE_NAME "TASK_PIPE"


bool check_args(int, char **);


int main(int argc , char *argv[]){

    /* verificar #argumentos */
    if (!check_args(argc, argv)) { printf("Erro nos parametros\n"); return EXIT_FAILURE; }

    int number_task  = atoi(argv[1]);
    int time_task    = atoi(argv[2]);
    int mips         = atoi(argv[3]);
    int max_time_exe = atoi(argv[4]);


    int fd_named_pipe;
    CHECK((fd_named_pipe = open(PIPE_NAME, O_WRONLY)), "ERRO A ABRIR NAMED PIPE\n");

    char string[1024];
    for (int i = 0; i < number_task; ++i) {
        sprintf(string, "%d,%d,%d", i+1, mips, max_time_exe);
        write(fd_named_pipe, string, sizeof(string));
        usleep(time_task*1000);

    }

    printf("Number of tasks: %d\nTime between tasks: %d\nMIPS: %d\nTime to execute: %d\n", 
    number_task, time_task, mips, max_time_exe);


    close(fd_named_pipe);
    return 0;
}


static bool is_digit(char *value) {
    for (int i = 0; value[i] != '\0'; ++i) {
        if (!(value[i] >= '0' && value[i] <= '9'))
            return false;
    }
    return true;
}

bool check_args(int argc , char *argv[]) {
    if(argc != 5){
        printf("Número de argumentos inválido\n");
        return false;
    }

    for (int i = 1; i < argc; ++i) {
        if (!is_digit(argv[i]))
            return false;
    }
    return true;
}