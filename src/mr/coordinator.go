package mr

import "log"
import "net"
import "os"
import "net/rpc"
import "net/http"
import "sync"
import "time"

const (
	Idle = "idle"
	InProgress = "in progress"
	IsDone = "done"
)

type Coordinator struct {
	mu 			sync.Mutex
	mapTasks 	[]Task
	reduceTasks []Task
	nReduce 	int
	files 		[]string
}

type Task struct {
	startTime 	time.Time
	status		string
}

// GetTask Handler
func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	allMapsDone := true
	for i := range c.mapTasks {
		if c.mapTasks[i].status != IsDone {
			allMapsDone = false
		}
		if c.mapTasks[i].status == Idle || 
		(c.mapTasks[i].status == InProgress &&
		time.Since(c.mapTasks[i].startTime) > 10*time.Second) {
			c.mapTasks[i].startTime = time.Now()
			c.mapTasks[i].status = InProgress
			reply.FileName = c.files[i]
			reply.NReduce = c.nReduce
			reply.TaskNumber = i
			reply.TaskType = MapTask
			return nil
		}
	}

	if !allMapsDone {
		reply.TaskType = WaitTask
		return nil
	}

	allReduceDone := true
	for i := range c.reduceTasks {
		if c.reduceTasks[i].status != IsDone {
			allReduceDone = false
		}
		if c.reduceTasks[i].status == Idle || 
		(c.reduceTasks[i].status == InProgress &&
		time.Since(c.reduceTasks[i].startTime) > 10*time.Second) {
			c.reduceTasks[i].startTime = time.Now()
			c.reduceTasks[i].status = InProgress
			reply.NMap = len(c.mapTasks)
			reply.TaskNumber = i
			reply.TaskType = ReduceTask
			return nil
		}
	}

	if !allReduceDone {
		reply.TaskType = WaitTask
		return nil
	}

	reply.TaskType = ExitTask
	return nil
}

func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if args.TaskType == MapTask {
		c.mapTasks[args.TaskNumber].status = IsDone
	} else if args.TaskType == ReduceTask {
		c.reduceTasks[args.TaskNumber].status = IsDone
	}

	return nil
}


// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.reduceTasks {
		if c.reduceTasks[i].status != IsDone{
			return false
		}
	}

	return true
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}
	c.files = files
	c.nReduce = nReduce

	c.mapTasks = make([]Task, len(files))
	for i := range c.mapTasks {
		c.mapTasks[i].status = Idle
	}

	c.reduceTasks 	:= make([]Task, nReduce)
	for i := range c.reduceTasks {
		c.reduceTasks[i].status = Idle
	}


	c.server(sockname)
	return &c
}
