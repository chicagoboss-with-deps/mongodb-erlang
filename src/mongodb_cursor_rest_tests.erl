%@doc Unit tests for mongo_cursor:rest/1 (no mongod needed; getmore batches come from a fake server on 127.0.0.1).
-module(mongodb_cursor_rest_tests).

-include_lib("eunit/include/eunit.hrl").
-include("mongo_protocol.hrl").

docs(Ns) -> [{n, N} || N <- Ns].

single_batch_test() ->
	Cursor = mongo_cursor:cursor({test, no_connection}, c, 0, {0, docs([1, 2, 3])}),
	?assertEqual(docs([1, 2, 3]), mongo_cursor:rest(Cursor)),
	?assert(mongo_cursor:is_closed(Cursor)).

empty_batch_test() ->
	Cursor = mongo_cursor:cursor({test, no_connection}, c, 0, {0, []}),
	?assertEqual([], mongo_cursor:rest(Cursor)),
	?assert(mongo_cursor:is_closed(Cursor)).

next_then_rest_test() ->
	Cursor = mongo_cursor:cursor({test, no_connection}, c, 0, {0, docs([1, 2, 3])}),
	?assertEqual({{n, 1}}, mongo_cursor:next(Cursor)),
	?assertEqual(docs([2, 3]), mongo_cursor:rest(Cursor)).

%% fake server answering each getmore with the next {CursorId, Docs} batch
reply_bin(ResponseTo, CursorId, Docs, CursorNotFound) ->
	Bins = << <<(bson_binary:put_document(D))/binary>> || D <- Docs >>,
	Flags = case CursorNotFound of true -> 1; false -> 0 end,
	Body = <<0:32/signed-little, ResponseTo:32/signed-little, 1:32/signed-little,
		Flags:32/little, CursorId:64/signed-little, 0:32/signed-little, (length(Docs)):32/signed-little, Bins/binary>>,
	<<(byte_size(Body) + 4):32/signed-little, Body/binary>>.

fake_server(Batches) ->
	{ok, L} = gen_tcp:listen(0, [binary, {active, false}, {packet, 0}, {reuseaddr, true}, {ip, {127,0,0,1}}]),
	{ok, Port} = inet:port(L),
	Parent = self(),
	spawn_link(fun () ->
		{ok, S} = gen_tcp:accept(L),
		Ops = [begin
			{ok, <<Len:32/signed-little>>} = gen_tcp:recv(S, 4),
			{ok, <<Id:32/signed-little, _:32, Op:32/signed-little, _/binary>>} = gen_tcp:recv(S, Len - 4),
			ok = gen_tcp:send(S, reply_bin(Id, Cid, Ds, NotFound)),
			Op end || {Cid, Ds, NotFound} <- Batches],
		Parent ! {ops, Ops},
		receive stop -> ok after 1000 -> ok end,
		gen_tcp:close(S), gen_tcp:close(L) end),
	Port.

multi_batch_test() ->
	mongodb_app:init([]),
	Port = fake_server([{42, docs([3, 4]), false}, {0, docs([5]), false}]),
	{ok, Conn} = mongo_connect:connect({"127.0.0.1", Port}, 2000),
	Cursor = mongo_cursor:cursor({test, Conn}, c, 0, {42, docs([1, 2])}),
	?assertEqual(docs([1, 2, 3, 4, 5]), mongo_cursor:rest(Cursor)),
	?assert(mongo_cursor:is_closed(Cursor)),
	receive {ops, Ops} -> ?assertEqual([2005, 2005], Ops) after 2000 -> erlang:error(no_ops) end,  % two OP_GET_MORE
	mongo_connect:close(Conn),
	ets:delete(mongodb_app).

expired_cursor_test() ->
	mongodb_app:init([]),
	Port = fake_server([{0, [], true}]),
	{ok, Conn} = mongo_connect:connect({"127.0.0.1", Port}, 2000),
	Cursor = mongo_cursor:cursor({test, Conn}, c, 0, {42, docs([1])}),
	?assertMatch({cursor_expired, Cursor}, catch mongo_cursor:rest(Cursor)),
	?assert(mongo_cursor:is_closed(Cursor)),
	mongo_connect:close(Conn),
	ets:delete(mongodb_app).
