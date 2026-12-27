package mr

const (
		MapTask = "map"
		ReduceTask = "reduce"
		WaitTask = "wait"
		ExitTask = "exit"
	)


// RPC for the worker asking coordinator for a task
type GetTaskArgs struct {

}

type GetTaskReply struct {
	FileName string
	NReduce int
	NMap int
	TaskNumber int
	TaskType string
}

// RPC for the worker telling the coordinator it finished its task
type ReportTaskArgs struct {
	TaskNumber int
	TaskType string
}

type ReportTaskReply struct {

}
