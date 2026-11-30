#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

/* Called only in the child created by the scheduler. It never returns. */
void logger_process(int pipe_read_fd, int pipe_write_fd)
{
    int output_fd;
    char buffer[512];

    close(pipe_write_fd);

    /* The logger receives scheduler events through its standard input. */
    if (dup2(pipe_read_fd, STDIN_FILENO) == -1) {
        _exit(1);
    }
    close(pipe_read_fd);

    output_fd = open("schedule.log", O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (output_fd == -1) {
        _exit(1);
    }

    for (;;) {
        ssize_t bytes_read = read(STDIN_FILENO, buffer, sizeof(buffer));
        ssize_t written = 0;

        if (bytes_read == 0) {
            break;
        }
        if (bytes_read == -1) {
            if (errno == EINTR) {
                continue;
            }
            close(output_fd);
            _exit(1);
        }

        while (written < bytes_read) {
            ssize_t count = write(output_fd, buffer + written,
                                  (size_t)(bytes_read - written));
            if (count == -1) {
                if (errno == EINTR) {
                    continue;
                }
                close(output_fd);
                _exit(1);
            }
            written += count;
        }
    }

    close(output_fd);
    close(STDIN_FILENO);
    _exit(0);
}
