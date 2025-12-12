package com.bjmashibing.system.concurrent;

import org.junit.Test;

import java.io.IOException;
import java.util.concurrent.*;
import java.util.concurrent.locks.AbstractQueuedSynchronizer;
import java.util.concurrent.locks.ReentrantLock;

public class BQueue {


    public static void main(String[] args) {

        LinkedBlockingDeque<String> queue = new LinkedBlockingDeque<>();


        try {
            String take = queue.take();

            queue.add(take);
        } catch (InterruptedException e) {


            throw new RuntimeException(e);
        }

    }


    @Test
    public void test() throws ExecutionException, InterruptedException, IOException {


        BlockingQueue<String> queue = new LinkedBlockingDeque<>();
        queue.take();

        RunnableFuture runnableFuture = new FutureTask(()->{
            System.out.println( Thread.currentThread().getName() + " start .....");
            try {
                Thread.sleep(1000);
                System.out.println( Thread.currentThread().getName() + " end...");
            } catch (InterruptedException e) {
                System.out.println(e.getMessage() + " being interrupted .....");
            }
            System.out.println( Thread.currentThread().getName() + " last end...");

        },"success");

        Thread t = new Thread(runnableFuture);

        t.start();



        int count = 0;
        while(true) {
            System.out.println( Thread.currentThread().getName() + " " + count + runnableFuture.isDone());
            if (count++ == 10){
                break;
            }
        }


        runnableFuture.cancel(false);

        Object o = null;
        if (runnableFuture.isDone()){
            System.out.println( Thread.currentThread().getName() + " " + o);

        }



        System.in.read();
    }


    @Test
    public void testFuture() throws ExecutionException, InterruptedException {



        RunnableFuture runnableFuture = new FutureTask(()->{
            System.out.println( Thread.currentThread().getName() + " start .....");
            try {
                Thread.sleep(10000);
                System.out.println( Thread.currentThread().getName() + " end...");
            } catch (InterruptedException e) {
                System.out.println(e.getMessage() + " being interrupted .....");
            }
        },"success");



        new Thread(()->{
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            System.out.println( Thread.currentThread().getName() + " oooxx...");
            runnableFuture.run();

        }).start();


        System.out.println(Thread.currentThread().getName() + " " + runnableFuture.isDone());

        Object o = runnableFuture.get();


        System.out.println( Thread.currentThread().getName() + " " + o);


    }




    @Test
    public void testCompleteFuture() throws ExecutionException, InterruptedException {


        CompletableFuture cf = new CompletableFuture<>();



//        new Thread(()->{
//            try {
//                Thread.sleep(5000);
//            } catch (InterruptedException e) {
//                throw new RuntimeException(e);
//            }
//            System.out.println( Thread.currentThread().getName() + " oooxx...");
//            cf.complete("success");
//        }).start();

        cf.thenRun(()->{
            System.out.println( Thread.currentThread().getName() + " start .....");
        });
        cf.complete( null );

        System.out.println(Thread.currentThread().getName() + " " + cf.isDone());
        cf.get();


        System.out.println( Thread.currentThread().getName() + " ");


    }



    @Test
    public void testCompleteFuture2() throws ExecutionException, InterruptedException, IOException {


        CompletableFuture<Void> voidCompletableFuture = CompletableFuture.runAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " start .....");
//            try {
//                Thread.sleep(1000);
//            } catch (InterruptedException e) {
//                throw new RuntimeException(e);
//            }
        });


        voidCompletableFuture.thenRunAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " 1...");
                        try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });
        voidCompletableFuture.thenRunAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " 2...");
        });
        voidCompletableFuture.thenRunAsync(() -> {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            System.out.println(Thread.currentThread().getName() + " 3...");
        });
        voidCompletableFuture.thenRunAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " 4...");
        });

        voidCompletableFuture.thenRunAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " 5...");
        });

        voidCompletableFuture.thenRunAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " 6...");
        });

        System.out.println( Thread.currentThread().getName() + " ");



        System.in.read();
    }


    @Test
    public void testCompleteFuture3() throws ExecutionException, InterruptedException, IOException {


        CompletableFuture<Void> voidCompletableFuture = CompletableFuture.runAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " start .....");
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });


        voidCompletableFuture.thenRun(() -> {
            System.out.println(Thread.currentThread().getName() + " 1...");
        });
        voidCompletableFuture.thenRun(() -> {
            System.out.println(Thread.currentThread().getName() + " 2...");
        });
        voidCompletableFuture.thenRun(() -> {
            System.out.println(Thread.currentThread().getName() + " 3...");
        });
        voidCompletableFuture.thenRun(() -> {
            System.out.println(Thread.currentThread().getName() + " 4...");
        });

        System.out.println( Thread.currentThread().getName() + " ");



        System.in.read();
    }




    @Test
    public void testCompleteFuture4() throws ExecutionException, InterruptedException, IOException {


        CompletableFuture<Void> voidCompletableFuture = CompletableFuture.runAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " start .....");
//            try {
//                Thread.sleep(1000);
//            } catch (InterruptedException e) {
//                throw new RuntimeException(e);
//            }
        });


        CompletableFuture<Void> voidCompletableFuture1 = voidCompletableFuture.thenRunAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " 1...");
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }).thenRunAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " 2...");
        }).thenRunAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " 3...");
        }).thenRunAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " 4...");
        }).thenRunAsync(() -> {
            System.out.println(Thread.currentThread().getName() + " 5...");
        });


        System.out.println( Thread.currentThread().getName() + " ");


        ReentrantLock lock = new ReentrantLock();
        lock.lock();
//        AbstractQueuedSynchronizer

        System.in.read();
    }



}
