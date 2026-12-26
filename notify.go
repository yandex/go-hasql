/*
   Copyright 2020 YANDEX LLC

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

package hasql

import "sync/atomic"

// updateSubscriber represents a waiter for newly checked node event
type updateSubscriber[T Querier] struct {
	ch        chan *Node[T]
	done      *atomic.Bool
	criterion NodeStateCriterion
}

// addUpdateSubscriber adds new subscriber to notification pool
func (cl *Cluster[T]) addUpdateSubscriber(criterion NodeStateCriterion, done *atomic.Bool) <-chan *Node[T] {
	// buffered channel is essential
	// read WaitForNode function for more information
	ch := make(chan *Node[T], 1)
	cl.subscribersMu.Lock()
	defer cl.subscribersMu.Unlock()
	cl.subscribers = append(cl.subscribers, updateSubscriber[T]{ch: ch, done: done, criterion: criterion})
	return ch
}

// notifyUpdateSubscribers sends appropriate nodes to registered subscribers.
// This function uses newly checked nodes to avoid race conditions
func (cl *Cluster[T]) notifyUpdateSubscribers(nodes CheckedNodes[T]) {
	cl.subscribersMu.Lock()
	defer cl.subscribersMu.Unlock()

	if len(cl.subscribers) == 0 {
		return
	}

	var nodelessWaiters []updateSubscriber[T]
	var notified bool
	// Notify all waiters
	for _, subscriber := range cl.subscribers {
		if subscriber.done.Load() {
			continue
		}

		node := pickNodeByCriterion(nodes, cl.picker, subscriber.criterion)
		if node == nil {
			// Put waiter back
			nodelessWaiters = append(nodelessWaiters, subscriber)
			continue
		}

		// We won't block here, read addUpdateWaiter function for more information
		subscriber.ch <- node
		notified = true
		// No need to close channel since we write only once and forget it so does the 'client'
	}

	// call tracer callback only if at least one waiter has been notified
	if notified && cl.tracer.WaitersNotified != nil {
		cl.tracer.WaitersNotified()
	}

	cl.subscribers = nodelessWaiters
}
