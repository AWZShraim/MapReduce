package mr

const (
		MapTask = "map"
		ReduceTask = "reduce"
		WaitTask = "wait"
		ExitTask = "exit"
	)

type GetTaskArgs struct {

}

type GetTaskReply struct {
	FileName string
	NReduce int
	NMap int
	TaskNumber int
	TaskType string
}

