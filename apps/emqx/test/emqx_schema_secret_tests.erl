%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(emqx_schema_secret_tests).

-include_lib("eunit/include/eunit.hrl").

-define(FILE_SRC, <<"file:///no/such/dir/secret">>).

convert(Value, Opts) ->
    emqx_schema_secret:convert_secret(Value, Opts).

%% Every form of a `file://' source that the converter accepts.
file_forms() ->
    [
        {binary, ?FILE_SRC},
        {string, binary_to_list(?FILE_SRC)},
        {chardata, [<<"file:">>, "///no/such", [<<"/dir/secret">>]]},
        {wrapped, emqx_secret:wrap_load({file, ?FILE_SRC})}
    ].

%% A converted file secret serializes back to the same `file://' source, with one prefix.
%% `make_serializable' and the config writer both go through `source/1'.
file_source_round_trip_test_() ->
    [
        {atom_to_list(Name), fun() ->
            Secret = convert(Value, #{}),
            ?assertEqual(?FILE_SRC, emqx_schema_secret:source(Secret)),
            ?assertEqual(?FILE_SRC, convert(Secret, #{make_serializable => true})),
            ?assertEqual(Secret, convert(convert(Secret, #{make_serializable => true}), #{}))
        end}
     || {Name, Value} <- file_forms()
    ].

%% A plain secret serializes back to its value.
plain_source_round_trip_test() ->
    Secret = convert(<<"pass">>, #{}),
    ?assertEqual(<<"pass">>, emqx_schema_secret:source(Secret)),
    ?assertEqual(<<"pass">>, convert(Secret, #{make_serializable => true})).
