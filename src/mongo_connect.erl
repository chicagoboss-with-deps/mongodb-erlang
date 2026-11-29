%@doc Thread-safe TCP connection to a MongoDB server with synchronous call and asynchronous send interface.
-module (mongo_connect).

-export_type ([host/0, connection/0, dbconnection/0, failure/0]).

-export ([host_port/1, read_host/1, show_host/1]).
-export ([connect/1, connect/2, ssl_connect/2, ssl_connect/3, conn_host/1, close/1, is_closed/1]).

-define (RECONNECT_TIMEOUT_MS, 5000).

-export ([call/3, send/2]). % for mongo_query and mongo_cursor
-ifdef (TEST).
-export ([reconnect_timeout/1]).
-endif.

-include_lib ("bson/include/bson_binary.hrl").

-type host() :: {inet:hostname(), 0..65535} | inet:hostname().
% Hostname and port. Port defaults to 27017 when missing

-spec host_port (host()) -> host().
%@doc Port explicitly filled in with defaut if missing
host_port ({Hostname, Port}) -> {hostname_string (Hostname), Port};
host_port (Hostname) -> {hostname_string (Hostname), 27017}.

-spec hostname_string (inet:hostname()) -> string().
%@doc Convert possible hostname atom to string
hostname_string (Name) when is_atom (Name) -> atom_to_list (Name);
hostname_string (Name) -> Name.

-spec show_host (host()) -> bson:utf8().
%@doc UString representation of host, ie. "Hostname:Port"
show_host (Host) ->
	{Hostname, Port} = host_port (Host),
	bson:utf8 (Hostname ++ ":" ++ integer_to_list (Port)).

-spec read_host (bson:utf8()) -> host().
%@doc Interpret ustring as host, ie. "Hostname:Port" -> {Hostname, Port}
read_host (UString) -> case string:tokens (bson:str (UString), ":") of
	[Hostname] -> host_port (Hostname);
	[Hostname, Port] -> {Hostname, list_to_integer (Port)} end.

-type reason() :: any().

-opaque connection() :: {connection, host(), mvar:mvar (gen_tcp:socket()), mvar:mvar(ssl:sslsocket()), timeout()}.
% Thread-safe, TCP connection to a MongoDB server.
% Passive raw binary socket.
% Type not opaque to mongo:connection_mode/2

-spec connect (host()) -> {ok, connection()} | {error, reason()}. % IO
%@doc Create connection to given MongoDB server or return reason for connection failure.
connect (Host) -> connect (Host, infinity).

-spec connect (host(), timeout()) -> {ok, connection()} | {error, reason()}. % IO
%@doc Create connection to given MongoDB server or return reason for connection failure. Timeout is used for initial connection and every call.
connect (Host, TimeoutMS) -> try mvar:create (fun () -> tcp_connect (host_port (Host), TimeoutMS) end, fun tcp_close/1)
	of VSocket -> {ok, {connection, host_port (Host), VSocket, false, TimeoutMS}}
	catch Reason -> {error, Reason} end.

ssl_connect(Host, Options) -> ssl_connect(Host, infinity, Options).

ssl_connect(Host, TimeoutMS, Options) -> try mvar:create(fun() -> tcp_ssl_connect(host_port(Host), TimeoutMS, Options) end, fun ssl:close/1)
	of SslSocket -> {ok, {connection, host_port(Host), false, SslSocket, TimeoutMS}}
	catch Reason -> {error, Reason} end.

-spec conn_host (connection()) -> host().
%@doc Host this is connected to
conn_host ({connection, Host, _VSocket, _SslSocket, _}) -> Host.

-spec close (connection()) -> ok. % IO
%@doc Close connection.
close ({connection, _Host, VSocket, SslSocket, _}) ->
	case VSocket =/= false of
		true ->
			mvar:terminate(VSocket);
		_ ->
			mvar:terminate(SslSocket)
	end.

-spec is_closed (connection()) -> boolean(). % IO
%@doc Has connection been closed?
is_closed ({connection, _, VSocket, SslSocket, _}) -> 
	case VSocket =/= false of
		true ->
			mvar:is_terminated (VSocket);
		_ ->
			mvar:is_terminated(SslSocket)
	end.

-type dbconnection() :: {mongo_protocol:db(), connection()}.

-type failure() :: {connection_failure, connection(), reason()}.

-spec call (dbconnection(), [mongo_protocol:notice()], mongo_protocol:request()) -> mongo_protocol:reply(). % IO throws failure()
%@doc Synchronous send and reply. Notices are sent right before request in single block. Exclusive access to connection during entire call.
call ({Db, Conn = {connection, Host, VSocket, SslSocket, TimeoutMS}}, Notices, Request) ->
	{MessagesBin, RequestId} = messages_binary (Db, Notices ++ [Request]),
	Call = fun (Socket) ->
		tcp_send (Socket, MessagesBin),
		<<?get_int32 (N)>> = tcp_recv (Socket, 4, TimeoutMS),
		tcp_recv (Socket, N-4, TimeoutMS) end,
	SslCall = fun (Socket) ->
		tcp_ssl_send (Socket, MessagesBin),
		<<?get_int32 (N)>> = tcp_ssl_recv (Socket, 4, TimeoutMS),
		tcp_ssl_recv (Socket, N-4, TimeoutMS) end,

	case VSocket =/= false of
		true ->
			try with_socket (VSocket, Host, TimeoutMS, Call) of
				ReplyBin ->
					{RequestId, Reply, <<>>} = mongo_protocol:get_reply (ReplyBin),
					Reply  % ^ ResponseTo must match RequestId
			catch
				throw: Reason -> throw ({connection_failure, Conn, Reason});
				exit: {noproc, _} -> throw ({connection_failure, Conn, closed}) end;
		_ ->
			try mvar:with (SslSocket, SslCall) of
				ReplyBin ->
					{RequestId, Reply, <<>>} = mongo_protocol:get_reply (ReplyBin),
					Reply  % ^ ResponseTo must match RequestId
			catch
				throw: Reason -> close (Conn), throw ({connection_failure, Conn, Reason});
				exit: {noproc, _} -> throw ({connection_failure, Conn, closed}) end
	end.

-spec send (dbconnection(), [mongo_protocol:notice()]) -> ok. % IO throws failure()
%@doc Asynchronous send (no reply). Don't know if send succeeded. Exclusive access to the connection during send.
send ({Db, Conn = {connection, Host, VSocket, SslSocket, TimeoutMS}}, Notices) ->
	{NoticesBin, _} = messages_binary (Db, Notices),
	Send = fun (Socket) -> tcp_send (Socket, NoticesBin) end,
	SslSend = fun(Socket) -> tcp_ssl_send(Socket, NoticesBin) end,

	case VSocket =/= false of
		true ->
			try with_socket (VSocket, Host, TimeoutMS, Send)
			catch
				throw: Reason -> throw ({connection_failure, Conn, Reason});
				exit: {noproc, _} -> throw ({connection_failure, Conn, closed}) end;
		_ ->
			try mvar:with (SslSocket, SslSend)
			catch
				throw: Reason -> close (Conn), throw ({connection_failure, Conn, Reason});
				exit: {noproc, _} -> throw ({connection_failure, Conn, closed}) end
	end.

-spec messages_binary (mongo_protocol:db(), [mongo_protocol:message()]) -> {binary(), mongo_protocol:requestid()}.
%@doc Binary representation of messages
messages_binary (Db, Messages) ->
	Build = fun (Message, {Bin, _}) -> 
		RequestId = mongodb_app:next_requestid(),
		MBin = mongo_protocol:put_message (Db, Message, RequestId),
		{<<Bin /binary, ?put_int32 (byte_size (MBin) + 4), MBin /binary>>, RequestId} end,
	lists:foldl (Build, {<<>>, 0}, Messages).

% Util %

-spec with_socket (mvar:mvar (gen_tcp:socket() | closed), host(), timeout(), fun ((gen_tcp:socket()) -> A)) -> A. % IO throws reason()
%@doc Run Act with exclusive access to the connection's socket. A socket that failed earlier, was closed by
% the server while idle, or holds unexpected unread bytes is replaced by a fresh one first. When Act fails
% the socket is closed and the failure thrown to the caller (the request is never retried); the next
% request on this connection opens a new socket.
with_socket (VSocket, Host, TimeoutMS, Act) ->
	case mvar:modify (VSocket, fun (Socket) -> socket_act (Socket, Host, TimeoutMS, Act) end) of
		{ok, Result} -> Result;
		{error, Reason} -> throw (Reason) end.

socket_act (closed, Host, TimeoutMS, Act) ->
	try tcp_connect (Host, reconnect_timeout (TimeoutMS)) of
		Socket -> run_act (Socket, Act)
	catch throw: Reason -> {closed, {error, Reason}} end;
socket_act (Socket, Host, TimeoutMS, Act) ->
	case gen_tcp:recv (Socket, 0, 0) of
		{error, timeout} -> run_act (Socket, Act);  % idle and open: the normal case
		_ClosedOrStray ->  % peer closed it, or bytes nobody asked for: never reuse
			tcp_close (Socket),
			socket_act (closed, Host, TimeoutMS, Act) end.

%@doc The connect timeout when a request reopens the socket. The connection's own timeout also bounds every
% receive and is long (boss_db passes 300 s); while the server's address does not answer at all (a stopped
% container, a host that is down), every request would wait that long for its connect. Cap it.
reconnect_timeout (infinity) -> ?RECONNECT_TIMEOUT_MS;
reconnect_timeout (TimeoutMS) -> erlang:min (TimeoutMS, ?RECONNECT_TIMEOUT_MS).

run_act (Socket, Act) ->
	try Act (Socket) of
		Result -> {Socket, {ok, Result}}
	catch throw: Reason -> tcp_close (Socket), {closed, {error, Reason}} end.

tcp_close (closed) -> ok;
tcp_close (Socket) -> gen_tcp:close (Socket).

tcp_connect ({Hostname, Port}, TimeoutMS) ->
	case gen_tcp:connect (Hostname, Port, [binary, {reuseaddr, true}, {active, false}, {packet, 0}, {nodelay, true}], TimeoutMS) of
		{ok, Socket} -> Socket;
		{error, Reason} -> throw (Reason)
	end.

tcp_ssl_connect ({Hostname, Port}, TimeoutMS, Options) ->
	SslOptions =[Options | [binary, {active, false}, {packet, 0}]],
	ssl:start(),
	case ssl:connect(Hostname, Port, SslOptions, TimeoutMS) of
		{ok, SslSocket} -> SslSocket;
		{error, Reason} -> throw (Reason)
	end.

tcp_send (Socket, Binary) -> case gen_tcp:send (Socket, Binary) of
	ok -> ok;
	{error, Reason} -> throw (Reason) end.

tcp_ssl_send (SslSocket, Binary) -> case ssl:send(SslSocket, Binary) of
	ok -> ok;
	{error, Reason} -> throw (Reason) end.

tcp_recv (Socket, N, TimeoutMS) -> case gen_tcp:recv (Socket, N, TimeoutMS) of
	{ok, Binary} -> Binary;
	{error, Reason} -> throw (Reason) end.

tcp_ssl_recv(SslSocket, N, TimeoutMS) -> case ssl:recv(SslSocket, N, TimeoutMS) of
	{ok, Binary} -> Binary;
	{error, Reason} -> throw(Reason) end.
