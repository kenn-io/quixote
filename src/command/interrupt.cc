// SPDX-License-Identifier: MIT
#include "command/interrupt.h"

#include <atomic>
#include <cerrno>
#include <system_error>

#ifdef _WIN32
#include <windows.h>
#else
#include <csignal>
#include <thread>
#include <unistd.h>
#endif

namespace quixote::command {
#ifdef _WIN32
struct Interrupt::State {
  std::atomic<bool> happened{false};
  // Windows calls it on a thread of its own.
  static BOOL WINAPI Handle(DWORD event) {
    auto* const state = current.load();
    if (event != CTRL_C_EVENT || !state || state->happened.exchange(true)) return FALSE;
    state->session->Cancel();
    return TRUE;
  }
  static inline std::atomic<State*> current{nullptr};
  Session* session = nullptr;
};

Interrupt::Interrupt(Session& session) : state_(std::make_unique<State>()) {
  state_->session = &session;
  State::current = state_.get();
  SetConsoleCtrlHandler(State::Handle, TRUE);
}

Interrupt::~Interrupt() {
  SetConsoleCtrlHandler(State::Handle, FALSE);
  State::current = nullptr;
}
#else
namespace {
int write_end = -1;  // Of the pipe below. A signal handler may not do more than to write a byte.
}  // namespace

struct Interrupt::State {
  std::atomic<bool> happened{false};
  int pipe[2] = {-1, -1};
  struct sigaction before {};
  std::thread thread;
};

Interrupt::Interrupt(Session& session) : state_(std::make_unique<State>()) {
  if (::pipe(state_->pipe)) throw std::system_error(errno, std::generic_category(), "cannot prepare for Ctrl-C");
  write_end = state_->pipe[1];
  state_->thread = std::thread([state = state_.get(), &session] {
    char byte = 0;
    while (::read(state->pipe[0], &byte, 1) < 0 && errno == EINTR) {}
    if (byte != 'c') return;
    state->happened = true;
    session.Cancel();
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
  ::close(state_->pipe[0]);
  ::close(state_->pipe[1]);
}
#endif

bool Interrupt::happened() const noexcept { return state_->happened; }
}  // namespace quixote::command
