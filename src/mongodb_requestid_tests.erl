%@doc Pure unit tests for request id generation (no mongod needed).
-module(mongodb_requestid_tests).

-include_lib("eunit/include/eunit.hrl").
-include_lib("bson/include/bson_binary.hrl").

with_counter(Start, Fun) ->
	mongodb_app:init([]),   % creates the named counter table, owned by this test process
	ets:insert(mongodb_app, {requestid_counter, Start}),
	try Fun() after ets:delete(mongodb_app) end.

wraps_to_one_after_int32_max_test() ->
	with_counter(16#7ffffffe, fun () ->
		?assertEqual(16#7fffffff, mongodb_app:next_requestid()),
		?assertEqual(1, mongodb_app:next_requestid()),
		?assertEqual(2, mongodb_app:next_requestid())
	end).

%% Every id handed out survives the int32 round trip that the reply's responseTo goes through.
ids_survive_int32_round_trip_test() ->
	with_counter(16#7fffffff - 3, fun () ->
		lists:foreach(fun (_) ->
			Id = mongodb_app:next_requestid(),
			<<?get_int32(Back)>> = <<?put_int32(Id)>>,
			?assertEqual(Id, Back)
		end, lists:seq(1, 10))
	end).

%% The reason for the wrap: without it the id after 16#7fffffff comes back as a negative responseTo.
unbounded_id_does_not_round_trip_test() ->
	Id = 16#80000000,
	<<?get_int32(Back)>> = <<?put_int32(Id)>>,
	?assertNotEqual(Id, Back).
