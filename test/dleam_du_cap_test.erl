%% Free の 1 日の DU の上限(limits 便):上限に届いた DB の組と断りの字
-module(dleam_du_cap_test).
-include_lib("eunit/include/eunit.hrl").

over_test() ->
    ok = dleam_du_cap:set([<<"shop_acme">>]),
    ?assert(dleam_du_cap:over(<<"shop_acme">>)),
    ?assertNot(dleam_du_cap:over(<<"shop_other">>)),
    ?assertNot(dleam_du_cap:over(undefined)),
    ok = dleam_du_cap:set([]),
    ?assertNot(dleam_du_cap:over(<<"shop_acme">>)).

refusal_test() ->
    ?assertEqual(<<"daily_unit_limit">>, dleam_du_cap:refusal()),
    M = dleam_du_cap:message(),
    ?assertNotEqual(nomatch, binary:match(M, <<"daily_unit_limit">>)),
    ?assertNotEqual(nomatch, binary:match(M, <<"00:00 UTC">>)),
    ?assertNotEqual(nomatch, binary:match(M, <<"10,000 DU">>)).
