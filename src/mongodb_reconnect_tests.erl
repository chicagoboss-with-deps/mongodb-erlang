%@doc Unit tests for connection recovery, against a fake server on 127.0.0.1 (no mongod needed).
-module(mongodb_reconnect_tests).

-include_lib("eunit/include/eunit.hrl").
-include("mongo_protocol.hrl").

%% Fake server: accepts connections one after another; Behaviours has one fun per connection,
%% called as Fun(Socket, ConnectionNumber). Every reply document is {conn, ConnectionNumber}.
fake_server(Behaviours) ->
	{ok, L} = gen_tcp:listen(0, [binary, {active, false}, {packet, 0}, {reuseaddr, true}, {ip, {127,0,0,1}}]),
	{ok, Port} = inet:port(L),
	Parent = self(),
	spawn_link(fun () -> serve(L, Behaviours, 1, Parent) end),
	Port.

serve(L, [], _, _) -> gen_tcp:close(L);
serve(L, [B | Bs], N, Parent) ->
	{ok, S} = gen_tcp:accept(L),
	B(S, N),
	Parent ! {served, N},
	serve(L, Bs, N + 1, Parent).

read_request(S) ->
	{ok, <<Len:32/signed-little>>} = gen_tcp:recv(S, 4),
	{ok, <<RequestId:32/signed-little, _/binary>>} = gen_tcp:recv(S, Len - 4),
	RequestId.

reply_bin(ResponseTo, N) ->
	Doc = bson_binary:put_document({conn, N}),
	Body = <<0:32/signed-little, ResponseTo:32/signed-little, 1:32/signed-little,
		0:32, 0:64/signed-little, 0:32/signed-little, 1:32/signed-little, Doc/binary>>,
	<<(byte_size(Body) + 4):32/signed-little, Body/binary>>.

%% behaviours
answer(K) -> fun (S, N) -> [ok = gen_tcp:send(S, reply_bin(read_request(S), N)) || _ <- lists:seq(1, K)], gen_tcp:close(S) end.
answer_then_hold(K) -> fun (S, N) -> [ok = gen_tcp:send(S, reply_bin(read_request(S), N)) || _ <- lists:seq(1, K)],
	receive stop -> ok after 2000 -> ok end, gen_tcp:close(S) end.
drop_without_reply() -> fun (S, _N) -> read_request(S), gen_tcp:close(S) end.
answer_twice() -> fun (S, N) -> Id = read_request(S), ok = gen_tcp:send(S, reply_bin(Id, N)), ok = gen_tcp:send(S, reply_bin(Id, N)),
	receive stop -> ok after 500 -> ok end, gen_tcp:close(S) end.

ask(Conn) ->
	#reply {documents = [Doc]} = mongo_connect:call({test, Conn}, [], #'query' {collection = c, selector = {}}),
	bson:at(conn, Doc).

wait_served(N) -> receive {served, N} -> timer:sleep(50) after 2000 -> erlang:error({not_served, N}) end.

setup() -> mongodb_app:init([]).   % request id counter table, owned by the test process
cleanup() -> ets:delete(mongodb_app).

%% The server closes an idle connection (mongod restart): the next request goes out on a new socket and succeeds.
server_closed_idle_connection_test() ->
	setup(),
	Port = fake_server([answer(1), answer_then_hold(1)]),
	{ok, Conn} = mongo_connect:connect({"127.0.0.1", Port}, 2000),
	?assertEqual(1, ask(Conn)),
	wait_served(1),
	?assertEqual(2, ask(Conn)),
	?assertNot(mongo_connect:is_closed(Conn)),
	mongo_connect:close(Conn),
	cleanup().

%% The server drops the connection mid-request: that request fails (it is never retried), the next one reconnects.
failure_mid_request_is_reported_then_recovers_test() ->
	setup(),
	Port = fake_server([drop_without_reply(), answer_then_hold(1)]),
	{ok, Conn} = mongo_connect:connect({"127.0.0.1", Port}, 2000),
	?assertMatch({connection_failure, _, closed}, catch ask(Conn)),
	?assertEqual(2, ask(Conn)),
	mongo_connect:close(Conn),
	cleanup().

%% Bytes nobody asked for are never handed to the next request.
stray_reply_is_not_delivered_test() ->
	setup(),
	Port = fake_server([answer_twice(), answer_then_hold(1)]),
	{ok, Conn} = mongo_connect:connect({"127.0.0.1", Port}, 2000),
	?assertEqual(1, ask(Conn)),
	timer:sleep(50),
	?assertEqual(2, ask(Conn)),
	mongo_connect:close(Conn),
	cleanup().

%% An explicitly closed connection stays closed, as before.
explicit_close_stays_closed_test() ->
	setup(),
	Port = fake_server([answer_then_hold(1)]),
	{ok, Conn} = mongo_connect:connect({"127.0.0.1", Port}, 2000),
	?assertEqual(1, ask(Conn)),
	mongo_connect:close(Conn),
	?assert(mongo_connect:is_closed(Conn)),
	?assertMatch({connection_failure, _, closed}, catch ask(Conn)),
	cleanup().

%% Server gone for good: the request fails with the connect error instead of hanging or crashing the owner.
server_gone_test() ->
	setup(),
	Port = fake_server([answer(1)]),   % listener closes after the first connection
	{ok, Conn} = mongo_connect:connect({"127.0.0.1", Port}, 2000),
	?assertEqual(1, ask(Conn)),
	wait_served(1),
	?assertMatch({connection_failure, _, econnrefused}, catch ask(Conn)),
	?assertMatch({connection_failure, _, econnrefused}, catch ask(Conn)),
	mongo_connect:close(Conn),
	cleanup().

%% A reopen waits at most 5 s for its connect, whatever the connection's (receive) timeout.
reconnect_timeout_is_capped_test() ->
	?assertEqual(5000, mongo_connect:reconnect_timeout(300000)),
	?assertEqual(5000, mongo_connect:reconnect_timeout(infinity)),
	?assertEqual(1000, mongo_connect:reconnect_timeout(1000)).
