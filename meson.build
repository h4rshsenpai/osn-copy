project('dsc', 'c', default_options: ['c_std=c23', 'warning_level=2'])

threads = dependency('threads')

common_src = files('common.c')

# scheduler and client each build from their own folder plus src/shared
shared_src = files('src/shared/job_event.c')

sched_inc = include_directories('.', 'src/shared', 'src/scheduler')
sched_src = files(
  'src/scheduler/control.c',
  'src/scheduler/discovery.c',
  'src/scheduler/heartbeat.c',
  'src/scheduler/job_events.c',
  'src/scheduler/jobs.c',
  'src/scheduler/logs.c',
  'src/scheduler/main.c',
  'src/scheduler/policy.c',
  'src/scheduler/session.c',
  'src/scheduler/workers.c',
)

client_inc = include_directories('.', 'src/shared', 'src/client')
client_src = files(
  'src/client/discovery.c',
  'src/client/jobs.c',
  'src/client/logs.c',
  'src/client/main.c',
  'src/client/repl.c',
)

worker_inc = include_directories('Worker', 'Worker/common')
worker_src = files(
  'Worker/common/job.c',
  'Worker/common/log.c',
  'Worker/cache.c',
  'Worker/diagnosis.c',
  'Worker/job_runner.c',
  'Worker/sandbox.c',
  'Worker/sha256.c',
  'Worker/telemetry.c',
)

executable('scheduler', sched_src, shared_src, common_src,
  include_directories: sched_inc)
executable('client', client_src, shared_src, common_src,
  include_directories: client_inc)
executable('worker', 'Worker/worker.c', common_src, worker_src,
  include_directories: worker_inc,
  dependencies: threads)
