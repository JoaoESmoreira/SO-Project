CC = gcc
FLAGS = -g -Wall -Wextra
OBJOF = offload_simulator.o cleaner.o maintenanceManager.o edgeServer.o taskManager.o readfile.o 
OBJMB = mobile_node.o
.PHONY: all clean

# GENERIC
all:	offs mob

offs:	$(OBJOF)
		$(CC) $(FLAGS) -pthread $(OBJOF) -o offload_simulator

mob:	$(OBJMB)
		$(CC) $(FLAGS) $(OBJMB) -o mobile_node

zip:	
		zip Projeto.zip -r *.c *.h Makefile configFile.txt *.pdf

clean:
		rm $(OBJOF) $(OBJMB) offload_simulator mobile_node log.txt TASK_PIPE offload.h.gch

%.o:	%.c
		$(CC) $(FLAGS) -c $^

# DEPENDENCIES
offload_simulator.o:	offload.h offload_simulator.c
cleaner.o:				offload.h cleaner.c
maintenanceManager.o:	offload.h maintenanceManager.c
edgeServer.o:			offload.h edgeServer.c
taskManager.o:			offload.h taskManager.c
readfile.o:				offload.h readfile.c

mobile_node.o:			mobile_node.c