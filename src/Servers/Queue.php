<?php

namespace Fomo\Servers;

use Carbon\Carbon;
use Swoole\Process;
use Symfony\Component\Console\Input\InputInterface;
use Fomo\Console\Style;
use Fomo\Redis\Redis;

class Queue
{
    public function __construct(
        protected Style $io,
        protected InputInterface $input,
        protected bool $daemonize
    ){}

    public function start(): void
    {
        // No pipe: the worker writes straight to whatever supervisor reads, and the parent
        // tracks the child through its pid instead of blocking on a read that Swoole 6 ends.
        $process = new Process(function (Process $process) {
            setQueueProcessId($process->pid);
            $this->runServices();

            while (true){
                // A worker whose parent was killed is reparented to init and keeps draining
                // while holding the queue lock, so the next supervised start loses to that
                // lock and supervisor gives up. Nothing supervises this process any more:
                // leave and let the parent's replacement own the queue.
                if (function_exists('posix_getppid') && posix_getppid() === 1) {
                    break;
                }

                $queue = Redis::getInstance()->lPop(env('APP_NAME' , 'Fomo') . 'Queue');
                if ($queue){
                    $data = json_decode($queue , true);
                    try {
                        (new $data['dispatcher'](...$data['parameters']))->handle();

                        if (!$this->daemonize){
                            $this->io->done("{$data['dispatcher']} .............. " . Carbon::now());
                        }
                    } catch (\Exception){
                        if (!$this->daemonize){
                            $this->io->failed("{$data['dispatcher']} .............. " . Carbon::now());
                        }

                        if (($this->input->getOption('retry') && !isset($data['retry'])) || (isset($data['retry']) && $data['retry'] > 0)){
                            Redis::getInstance()->rPush(env('APP_NAME' , 'Fomo') . 'Queue' , json_encode([
                                'dispatcher' => $data['dispatcher'] ,
                                'parameters' => [...$data['parameters']] ,
                                'retry' => (isset($data['retry'])) ? $data['retry'] - 1 : (int) $this->input->getOption('retry') - 1 ,
                            ]));
                            continue;
                        }

                        try {
                            (new $data['dispatcher'](...$data['parameters']))->failed();
                        } catch (\Exception){}
                    }
                }

                if (!$queue){
                    sleep(1);
                }
            }
        }, false, 0, true);

        $process->start();

        register_shutdown_function(static function () use ($process) {
            if ($process->pid && Process::kill($process->pid, 0)) {
                Process::kill($process->pid, 15);
            }
        });

        if (!$this->daemonize){
            // Supervisor watches this pid, not the worker. Returning hands the worker — and the
            // queue lock — to init, which is exactly what happened when read() came back after
            // ~60s on Swoole 6 while the worker kept draining. Stay alive as long as it does;
            // exit when it dies so supervisor restarts the pair.
            while (true) {
                // wait(false) both reaps the child and reports its exit. A bare kill($pid, 0)
                // check is not enough: a SIGKILLed worker stays a zombie until reaped, and the
                // pid keeps answering "alive" while nothing is draining the queue.
                $status = Process::wait(false);
                if ($status !== false) {
                    $this->io->error("queue worker {$status['pid']} exited (code {$status['code']}); leaving so supervisor can restart it");
                    return;
                }

                sleep(1);
            }
        }
    }

    protected function runServices(): void
    {
        foreach (config('server.services') as $service){
            (new $service)->boot();
        }
    }
}