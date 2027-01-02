// SPDX-License-Identifier: MIT
#include "command/interrupt.h"

#include <atomic>
#include <cerrno>
#include <system_error>

#ifdef _WIN32
#include <mutex>
#include <windows.h>
#else
#include <algorithm>
#include <climits>
#include <csignal>
#include <poll.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#endif

namespace quixote::command {
#ifdef _WIN32
struct Interrupt::State {
  std::atomic<bool> happened{false};
  // Windows calls it on a thread of its own, and does not wait for it when the handler is removed. So both hold the lock.
  static BOOL WINAPI Handle(DWORD event) {
    if (event != CTRL_C_EVENT) return FALSE;
    const std::lock_guard lock(mutex);
    if (!current || current->happened.exchange(true)) return FALSE;
    current->session->Cancel();
    return TRUE;
  }
  static inline std::mutex mutex;
  static inline State* current = nullptr;
  Session* session = nullptr;
};

Interrupt::Interrupt(Session& session) : state_(std::make_unique<State>()) {
  state_->session = &session;
  {
    const std::lock_guard lock(State::mutex);
    State::current = state_.get();
  }
  SetConsoleCtrlHandler(State::Handle, TRUE);
}

Interrupt::~Interrupt() {
  SetConsoleCtrlHandler(State::Handle, FALSE);
  const std::lock_guard lock(State::mutex);
  State::current = nullptr;
}

// Here, a second Ctrl-C ends a program that waits for its reader.
std::size_t Interrupt::Writable(std::FILE*, std::size_t wanted) const noexcept { return happened() ? 0 : wanted; }
#else
namespace {
int write_end = -1;  // Of the pipe below. A signal handler may not do more than to write a byte.
}  // namespace

struct Interrupt::State {
  std::atomic<bool> happened{false};
  int pipe[2] = {-1, -1};  // The signal handler writes into it, and the thread reads from it.
  int told[2] = {-1, -1};  // The thread closes its second end after a Ctrl-C, which poll() sees at the other one.
  bool output_is_pipe = false, errors_are_pipe = false;
  struct sigaction before {};
  std::thread thread;
};

Interrupt::Interrupt(Session& session) : state_(std::make_unique<State>()) {
  if (::pipe(state_->pipe) || ::pipe(state_->told)) throw std::system_error(errno, std::generic_category(), "cannot prepare for Ctrl-C");
  const auto is_pipe = [](int file) {
    struct stat is {};
    return !::fstat(file, &is) && (S_ISFIFO(is.st_mode) || S_ISSOCK(is.st_mode));
  };
  state_->output_is_pipe = is_pipe(STDOUT_FILENO), state_->errors_are_pipe = is_pipe(STDERR_FILENO);
  write_end = state_->pipe[1];
  state_->thread = std::thread([state = state_.get(), &session] {
    char byte = 0;
    while (::read(state->pipe[0], &byte, 1) < 0 && errno == EINTR) {}
    if (byte == 'c') {
      state->happened = true;
      session.Cancel();
    }
    ::close(state->told[1]);
  });
  struct sigaction action {};
  action.sa_handler = [](int) {
    const int error = errno;
    [[maybe_unused]] const auto written = ::write(write_end, "c", 1);
    errno = error;
  };
  action.sa_flags = SA_RESTART | static_cast<int>(SA_RESETHAND);
  ::sigaction(SIGINT, nullptr, &state_->before);
  // A shell lets a program in the background ignore Ctrl-C, and so it stays.
  if (state_->before.sa_handler != SIG_IGN) ::sigaction(SIGINT, &action, nullptr);
}

Interrupt::~Interrupt() {
  ::sigaction(SIGINT, &state_->before, nullptr);
  [[maybe_unused]] const auto written = ::write(state_->pipe[1], "e", 1);
  state_->thread.join();
  write_end = -1;
  for (const int end : {state_->pipe[0], state_->pipe[1], state_->told[0]}) ::close(end);
}

std::size_t Interrupt::Writable(std::FILE* file, std::size_t wanted) const noexcept {
  if (happened()) return 0;
  if (!(file == stdout ? state_->output_is_pipe : state_->errors_are_pipe)) return wanted;
  // macOS says nothing about an end that is asked for no event.
  pollfd ends[] = {{::fileno(file), POLLOUT, 0}, {state_->told[0], POLLIN, 0}};
  while (::poll(ends, 2, -1) < 0 && errno == EINTR) {}
  // So many bytes fit into a pipe that is ready.
  return happened() || ends[1].revents ? 0 : std::min<std::size_t>(wanted, PIPE_BUF);
}
#endif

bool Interrupt::happened() const noexcept { return state_->happened; }
}  // namespace quixote::command
