%% Copyright (c) 2026 Benoit Chesneau. Licensed under the MIT License.
%% See the LICENSE file at the project root.
%%
%% @doc
%% A loopback HTTP/1.1 server that answers canned JSON per path and
%% records what it received, so a case can assert the exact request
%% the backend sent. One request per connection; the answer carries
%% `connection: close`.
%%
%% Start it in `init_per_testcase` and stop it in `end_per_testcase`:
%% the listen socket and the ETS table belong to the test case process,
%% which is alive for the whole case, and a port dies with its owner.
%% @end
-module(mock_openai).

-export([start/1, stop/1, port/1, set_response/3, clear/1, requests/1]).

-export_type([server/0]).

-type response() :: {Status :: pos_integer(), Body :: binary(), DelayMs :: non_neg_integer()}.
-type request() :: {Method :: binary(), Path :: binary(), Headers :: #{binary() => binary()}, Body :: binary()}.
-type server() :: #{port := inet:port_number()}.

-define(TABLE, mock_openai).

-spec start(#{binary() => response()}) -> {ok, server()}.
start(Responses) ->
    try ets:delete(?TABLE) catch _:_ -> ok end,
    _ = ets:new(?TABLE, [named_table, public, set]),
    true = ets:insert(?TABLE, {responses, Responses}),
    true = ets:insert(?TABLE, {requests, []}),
    {ok, LSock} = gen_tcp:listen(0, [
        binary,
        {packet, raw},
        {active, false},
        {ip, {127, 0, 0, 1}},
        {reuseaddr, true}
    ]),
    {ok, Port} = inet:port(LSock),
    _Acceptor = spawn(fun() -> accept_loop(LSock) end),
    {ok, #{port => Port, lsock => LSock}}.

-spec stop(server()) -> ok.
stop(#{lsock := LSock}) ->
    gen_tcp:close(LSock),
    ets:delete(?TABLE),
    ok.

-spec port(server()) -> inet:port_number().
port(#{port := Port}) ->
    Port.

-spec set_response(server(), binary(), response()) -> ok.
set_response(_Server, Path, Response) ->
    [{responses, Responses}] = ets:lookup(?TABLE, responses),
    true = ets:insert(?TABLE, {responses, maps:put(Path, Response, Responses)}),
    ok.

-spec clear(server()) -> ok.
clear(_Server) ->
    true = ets:insert(?TABLE, {requests, []}),
    ok.

-spec requests(server()) -> [request()].
requests(_Server) ->
    [{requests, Reqs}] = ets:lookup(?TABLE, requests),
    lists:reverse(Reqs).

%% ============================================================================
%% Internal
%% ============================================================================

accept_loop(LSock) ->
    case gen_tcp:accept(LSock) of
        {ok, Sock} ->
            _ = spawn(fun() -> handle(Sock) end),
            accept_loop(LSock);
        {error, closed} ->
            ok
    end.

handle(Sock) ->
    case read_request(Sock) of
        {ok, {_Method, Path, _Headers, _Body} = Req} ->
            record(Req),
            case lookup(Path) of
                {Status, RespBody, Delay} ->
                    timer:sleep(Delay),
                    send_response(Sock, Status, RespBody);
                not_found ->
                    send_response(Sock, 404, error_body(<<"no mock response">>))
            end;
        {error, _} ->
            ok
    end,
    gen_tcp:close(Sock).

record(Req) ->
    [{requests, Reqs}] = ets:lookup(?TABLE, requests),
    true = ets:insert(?TABLE, {requests, [Req | Reqs]}),
    ok.

lookup(Path) ->
    [{responses, Responses}] = ets:lookup(?TABLE, responses),
    maps:get(Path, Responses, not_found).

read_request(Sock) ->
    case recv_headers(Sock, <<>>) of
        {ok, Head, Rest} ->
            [ReqLine | HeaderLines] = binary:split(Head, <<"\r\n">>, [global]),
            case binary:split(ReqLine, <<" ">>, [global]) of
                [Method, Path, _Version] ->
                    Headers = parse_headers(HeaderLines),
                    N = binary_to_integer(
                        maps:get(<<"content-length">>, Headers, <<"0">>)
                    ),
                    case take_body(Sock, N, Rest) of
                        {ok, Body} -> {ok, {Method, Path, Headers, Body}};
                        {error, _} = E -> E
                    end;
                _ ->
                    {error, bad_request}
            end;
        {error, _} = E ->
            E
    end.

parse_headers(Lines) ->
    maps:from_list([
        begin
            [K, V] = binary:split(L, <<":">>),
            {string:lowercase(K), string:trim(V, leading)}
        end
     || L <- Lines, L =/= <<>>
    ]).

%% Returns the head before the blank line and the bytes already read
%% past it, which may hold part of the body.
recv_headers(Sock, Acc) ->
    case binary:match(Acc, <<"\r\n\r\n">>) of
        {Pos, Len} ->
            {ok, binary:part(Acc, 0, Pos), binary:part(Acc, Pos + Len, byte_size(Acc) - Pos - Len)};
        nomatch ->
            case gen_tcp:recv(Sock, 0, 10000) of
                {ok, Data} -> recv_headers(Sock, <<Acc/binary, Data/binary>>);
                {error, _} = E -> E
            end
    end.

take_body(_Sock, N, Acc) when byte_size(Acc) >= N ->
    {ok, binary:part(Acc, 0, N)};
take_body(Sock, N, Acc) ->
    case gen_tcp:recv(Sock, 0, 10000) of
        {ok, Data} -> take_body(Sock, N, <<Acc/binary, Data/binary>>);
        {error, _} = E -> E
    end.

send_response(Sock, Status, Body) ->
    Head = [
        "HTTP/1.1 ",
        integer_to_binary(Status),
        " ",
        reason(Status),
        "\r\ncontent-type: application/json\r\ncontent-length: ",
        integer_to_binary(byte_size(Body)),
        "\r\nconnection: close\r\n\r\n"
    ],
    gen_tcp:send(Sock, [Head, Body]).

error_body(Msg) ->
    iolist_to_binary(
        json:encode(#{<<"error">> => #{<<"message">> => Msg, <<"type">> => <<"mock">>}})
    ).

reason(200) -> <<"OK">>;
reason(400) -> <<"Bad Request">>;
reason(401) -> <<"Unauthorized">>;
reason(403) -> <<"Forbidden">>;
reason(404) -> <<"Not Found">>;
reason(413) -> <<"Content Too Large">>;
reason(422) -> <<"Unprocessable Content">>;
reason(429) -> <<"Too Many Requests">>;
reason(500) -> <<"Internal Server Error">>;
reason(_) -> <<"Status">>.
