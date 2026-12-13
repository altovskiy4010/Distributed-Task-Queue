package main

import (
	"fmt"

	"github.com/altovskiy4010/Distributed-Task-Queue/internal/queue"
)

func main() {
	queue := queue.InMemoryQueue{}

	photo, err1 := queue.Enqueue("compress photo", []byte(`{"width": 1280, "height": 720}`))
	video, err2 := queue.Enqueue("compress video", []byte(`{"width": 1920, "height": 1080, "fps": `))
	audio, err3 := queue.Enqueue(" ", []byte(`{"format": "mp3"}`))

	if err1 != nil {
		fmt.Println(err1)
	} else {
		if photoTask, err4 := queue.GetByID(photo.ID); err4 == nil {
			fmt.Println("photo task status: ", photoTask.Status)
		}
	}

	if err2 != nil {
		fmt.Println(err2)
	} else {
		if videoTask, err5 := queue.GetByID(video.ID); err5 == nil {
			fmt.Println("video task status: ", videoTask.Status)
		}
	}

	if err3 != nil {
		fmt.Println(err3)
	} else {
		if audioTask, err6 := queue.GetByID(audio.ID); err6 == nil {
			fmt.Println("audio task status: ", audioTask.Status)
		}
	}
}
