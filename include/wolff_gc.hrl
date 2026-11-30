%% Count completed Kafka batches independently in each worker. The timer
%% runs after the batch handler returns, so its temporary terms are dead.
-define(HEAP_GC_BATCHES, 32).
-define(HEAP_GC_DELAY_MS, 1000).
-define(HEAP_GC_MIN_BYTES, (128 * 1024 * 1024)).
-define(HEAP_GC_LOW_MAILBOX, 8).

heap_gc_batch_done(#{heap_gc_batches := Ref} = State) when is_reference(Ref) ->
    State;
heap_gc_batch_done(State) ->
    case maps:get(heap_gc_batches, State, 0) + 1 of
        ?HEAP_GC_BATCHES -> heap_gc_later(State);
        Count -> State#{heap_gc_batches => Count}
    end.

heap_gc_later(State) ->
    Ref = erlang:start_timer(?HEAP_GC_DELAY_MS, self(), wolff_heap_gc),
    State#{heap_gc_batches => Ref}.

heap_gc_check(State) ->
    case erlang:process_info(self(), message_queue_len) of
        {message_queue_len, Len} when Len =< ?HEAP_GC_LOW_MAILBOX ->
            {total_heap_size, HeapWords} = erlang:process_info(self(), total_heap_size),
            HeapBytes = HeapWords * erlang:system_info(wordsize),
            case HeapBytes >= ?HEAP_GC_MIN_BYTES of
                true -> _ = erlang:garbage_collect();
                false -> ok
            end,
            maps:remove(heap_gc_batches, State);
        _ ->
            heap_gc_later(State)
    end.
