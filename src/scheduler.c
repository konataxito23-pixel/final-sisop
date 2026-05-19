i#include "scheduler.h"
#include "pcb.h"
#include "ready_queue.h"
#include "timer.h"
#include "monitor.h"
#include "platform/platform.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <sys/wait.h>
#include <time.h>
#include <libgen.h>

pcb_t process_table[MAX_PROCESSES];

int process_count = 0;

int current_running = -1;

static int scheduler_active = 0;

static double timespec_diff_ms(
    struct timespec end,
    struct timespec start
) {
    double sec =
        (double)(end.tv_sec - start.tv_sec) * 1000.0;

    double nsec =
        (double)(end.tv_nsec - start.tv_nsec) / 1000000.0;

    return sec + nsec;
}

void scheduler_init(void) {

    process_count = 0;

    current_running = -1;

    scheduler_active = 0;

    rq_init();
}

void scheduler_stop(void) {

    timer_stop();

    for (int i = 0; i < process_count; i++) {

        if (process_table[i].state != PROC_TERMINATED) {

            kill(process_table[i].pid, SIGKILL);

            waitpid(process_table[i].pid, NULL, 0);

            process_table[i].state = PROC_TERMINATED;
        }
    }

    scheduler_active = 0;
}

int scheduler_is_running(void) {
    return scheduler_active;
}

void scheduler_install_sigchld(void (*handler)(int)) {

    struct sigaction sa;

    memset(&sa, 0, sizeof(sa));

    sa.sa_handler = handler;

    sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;

    sigemptyset(&sa.sa_mask);

    sigaction(SIGCHLD, &sa, NULL);
}

int scheduler_create_process(const char *path, const char *arg) {

    if (process_count >= MAX_PROCESSES) {
        fprintf(stderr, "Process table llena.\n");
        return -1;
    }

    pid_t pid = fork();

    if (pid < 0) {
        perror("fork");
        return -1;
    }

    if (pid == 0) {

        if (platform_uses_ptrace()) {
            platform_trace_child();
        }

        if (arg != NULL) {
            execl(path, path, arg, NULL);
        } else {
            execl(path, path, NULL);
        }

        perror("execl");

        _exit(1);
    }

    int status;

    if (platform_uses_ptrace()) {

        waitpid(pid, &status, 0);

        if (!WIFSTOPPED(status)) {

            kill(pid, SIGKILL);

            return -1;
        }
    }

    if (platform_stop_process(pid) < 0) {

        perror("platform_stop_process");

        kill(pid, SIGKILL);

        return -1;
    }

    waitpid(pid, &status, WUNTRACED);

    int idx = process_count;

    char *copy = strdup(path);

    char *short_name = basename(copy);

    pcb_init(&process_table[idx], pid, short_name);

    free(copy);

    process_table[idx].state = PROC_READY;

    if (platform_uses_ptrace()) {

        if (platform_get_registers(
                pid,
                &process_table[idx].registers) == 0) {

            process_table[idx].regs_valid = 1;
        }

        platform_detach(pid);
    }

    process_count++;

    rq_enqueue(idx);

    monitor_emit_created(
        pid,
        process_table[idx].name
    );

    if (process_table[idx].regs_valid) {

        monitor_emit_registers(
            pid,
            process_table[idx].registers.pc,
            process_table[idx].registers.sp
        );
    }

    return idx;
}

void scheduler_start(int slice_ms) {

    if (rq_is_empty()) {
        return;
    }

    int idx = rq_dequeue();

    current_running = idx;

    process_table[idx].state = PROC_RUNNING;

    clock_gettime(
        CLOCK_MONOTONIC,
        &process_table[idx].last_started
    );

    platform_resume_process(
        process_table[idx].pid
    );

    scheduler_active = 1;

    timer_init(slice_ms, scheduler_tick);

    timer_start();
}

void scheduler_tick(int signum) {

    (void)signum;

    if (!scheduler_active || current_running < 0) {
        return;
    }

    int old_idx = current_running;

    pcb_t *current = &process_table[old_idx];

    platform_stop_process(current->pid);

    int status;

    waitpid(current->pid, &status, WUNTRACED);

    struct timespec now;

    clock_gettime(CLOCK_MONOTONIC, &now);

    double elapsed =
        timespec_diff_ms(
            now,
            current->last_started
        );

    current->cpu_time_ms += elapsed;

    current->context_switches++;

    current->state = PROC_READY;

    rq_enqueue(old_idx);

    if (rq_is_empty()) {

        current_running = -1;

        scheduler_active = 0;

        timer_stop();

        return;
    }

    int next_idx = rq_dequeue();

    pcb_t *next = &process_table[next_idx];

    next->state = PROC_RUNNING;

    clock_gettime(
        CLOCK_MONOTONIC,
        &next->last_started
    );

    platform_resume_process(next->pid);

    monitor_emit_switch(
        current->pid,
        next->pid,
        timer_get_slice()
    );

    current_running = next_idx;
}

void scheduler_sigchld(int signum) {

    (void)signum;

    int status;

    pid_t pid;

    while ((pid = waitpid(
                -1,
                &status,
                WNOHANG)) > 0) {

        for (int i = 0; i < process_count; i++) {

            if (process_table[i].pid == pid &&
                process_table[i].state != PROC_TERMINATED) {

                process_table[i].state =
                    PROC_TERMINATED;

                monitor_emit_terminated(
                    pid,
                    process_table[i].cpu_time_ms,
                    process_table[i].context_switches
                );

                if (i == current_running) {

                    current_running = -1;

                    if (!rq_is_empty()) {

                        int next = rq_dequeue();

                        process_table[next].state =
                            PROC_RUNNING;

                        clock_gettime(
                            CLOCK_MONOTONIC,
                            &process_table[next].last_started
                        );

                        platform_resume_process(
                            process_table[next].pid
                        );

                        current_running = next;

                    } else {

                        scheduler_active = 0;

                        timer_stop();
                    }

                } else {

                    rq_remove(i);
                }

                break;
            }
        }
    }
}