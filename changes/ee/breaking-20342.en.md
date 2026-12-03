The default `acl.conf` no longer allows clients with the username `dashboard` to subscribe to `$SYS/#`, and it now denies all clients access to the `$LINK/#` topics.

The shipped `etc/acl.conf` used to start with the rule `{allow, {username, "dashboard"}, subscribe, ["$SYS/#"]}.`. The rule is now a comment in the file, so a client with that username is treated like any other client. To keep the previous behavior, uncomment the rule in `etc/acl.conf`, or add an equivalent rule to the authorization source you use.

The file also gains the rule `{deny, all, all, ["$LINK/#"]}.`. Topics under `$LINK/` carry cluster-link traffic between EMQX clusters, and clients can no longer publish or subscribe to them. A cluster that accepts a cluster link must allow the link's username to publish and subscribe to `$LINK/#`, with a rule placed before the deny rule or in an authorization source that is checked first.

Both changes apply to new installations and to deployments that use the shipped file unchanged.
