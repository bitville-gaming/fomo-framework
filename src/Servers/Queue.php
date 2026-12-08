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
        // No pipe and coroutines on: the worker writes straight to whatever reads the
        // parent's output, and the parent tracks the child by pid instead of blocking on
        // read(). Swoole 6 makes that read() return at once, so the parent used to exit
        // right after spawning and left an unsupervised worker holding the queue pid.
        $process = new Process(function (Process $process) {
            setQueueProcessId($process->pid);
            $this->runServices();

            while (true){
                // Parent gone: this worker is unsupervised yet still owns the queue pid, so
                // it has to stop or the next queue:start can never pass queueServerIsRunning().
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
            while (true) {
                // wait() reaps the child and reports its exit. A bare kill($pid, 0) keeps
                // answering "alive" for a zombie, so supervisor would see a healthy parent
                // while nothing drains the queue.
                $status = Process::wait(false);
                if ($status !== false) {
                    $this->io->error("queue worker {$status['pid']} exited (code {$status['code']}); exiting so supervisor can restart it");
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