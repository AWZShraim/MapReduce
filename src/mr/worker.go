package mr

import "fmt"
import "log"
import "net/rpc"
import "hash/fnv"
import "os"
import "time"
import "encoding/json"
import "sort"


// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

	type ByKey []KeyValue
	func (a ByKey) Len() int			{ return len(a)}
	func (a ByKey) Swap(i, j int)		{ a[i], a[j] = a[j], a[i] }
	func (a ByKey) Less(i, j int) bool	{return a[i].Key < a[j].Key}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

func doMap(fileName string, taskNumber int, nReduce int, mapf func(string, string) []KeyValue) {
	contents, err := os.ReadFile(fileName)
	if err != nil {
		log.Fatalf("cannot read %v", fileName)
	}
	kva := mapf(fileName, string(contents))
	buckets := make([][]KeyValue, nReduce)

	for _, kv := range kva {
		b := ihash(kv.Key) % nReduce
		buckets[b] = append(buckets[b], kv)
	}

	for b, bucket := range buckets {
		name := fmt.Sprintf("mr-%d-%d", taskNumber, b)
		tmp, err := os.CreateTemp(".", "mr-tmp-*")
		if err != nil {
			log.Fatalf("cannot create %v", name)
		}

		enc := json.NewEncoder(tmp)
		for _, kv := range bucket {
			enc.Encode(&kv)
		}

		tmp.Close()
		os.Rename(tmp.Name(), name)
	}
}

func doReduce(taskNumber int, nMap int, reducef func(string, []string) string) {
	var kva []KeyValue
	for i := range nMap {
		name := fmt.Sprintf("mr-%d-%d", i, taskNumber)

		file, err := os.Open(name)
		if err != nil {
			log.Fatalf("cannot open %v", name)
		}

		dec := json.NewDecoder(file)
		for  {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kva = append(kva, kv)
		}
		file.Close()
	}

	sort.Sort(ByKey(kva))

	outName := fmt.Sprintf("mr-out-%d", taskNumber)
	tmp ,err := os.CreateTemp(".", "mr-tmp-*")
	if err != nil {
		log.Fatalf("cannot create %v", outName)
	}

	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := reducef(kva[i].Key, values)
		fmt.Fprintf(tmp, "%v %v\n", kva[i].Key, output)
		i = j 
	}

	tmp.Close()
	os.Rename(tmp.Name(), outName)
}


// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {
	coordSockName = sockname
	
	for {
		args := GetTaskArgs{}
		reply := GetTaskReply{}
		ok := call("Coordinator.GetTask", &args, &reply)
		if !ok {
			return
		}

		switch reply.TaskType {
		case MapTask:
			doMap(reply.FileName, reply.TaskNumber, reply.NReduce, mapf)
			argsR := ReportTaskArgs{TaskNumber: reply.TaskNumber, TaskType: MapTask}
			replyR := ReportTaskReply{}
			call("Coordinator.ReportTask", &argsR, &replyR)
		case ReduceTask:
			doReduce(reply.TaskNumber, reply.NMap, reducef)
			argsR := ReportTaskArgs{TaskNumber: reply.TaskNumber, TaskType: ReduceTask}
			replyR := ReportTaskReply{}
			call("Coordinator.ReportTask", &argsR, &replyR)
		case WaitTask:
			time.Sleep(time.Second)
		case ExitTask:
			return
		}
	}
	

}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
