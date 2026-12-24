# Pluggable authentication and authorisation

How one router takes its peers' identities, and the decisions about them, from different systems: D-Bus and polkit, AWS IAM behind CloudFront, TLS certificates and tokens, and MQTT brokers. **Nothing here is built**; names that are not in the code are proposed and have not been compiled. What the router does today is in the rustdoc of `crates/teatro-router`, and its threat model in [router.md](router.md).

## What each system gives

| System           | Who the peer is                                                   | Who vouches for it            | Who authorises                                             |
| ---------------- | ----------------------------------------------------------------- | ----------------------------- | ---------------------------------------------------------- |
| D-Bus and polkit | the unique bus name of the sender, which gives user and group ids | the bus                       | D-Bus policy before the message arrives, polkit per action |
| CloudFront, IAM  | the ARN of an IAM user                                            | AWS STS                       | rules over the user's IAM groups                           |
| mTLS and HTTPS   | a certificate or a token                                          | TLS, or the token's signature | rules, or the scopes of the token                          |
| MQTT             | a segment of the topic that the broker lets only that user write  | the broker                    | the broker's ACL before the message arrives, rules too     |

## Constraints and reasons

- **CloudFront is not an identity source.** Its documentation shows no authentication of viewers with IAM, and a signed URL names a [key, not a user](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/private-content-trusted-signers.html). So the identity has to be in the request itself.
- **AWS never sends IAM groups along.** [STS](https://docs.aws.amazon.com/STS/latest/APIReference/API_GetCallerIdentity.html) returns an account, an id and an ARN. The groups of a user take [another question](https://docs.aws.amazon.com/IAM/latest/APIReference/API_ListGroupsForUser.html), which the border silo needs AWS permissions for.
- **An MQTT message does not say who published it.** Its user properties come from the publisher, and the broker passes them on as they are. What an ACL checks is the topic.
- **D-Bus policy matches [header fields](https://dbus.freedesktop.org/doc/dbus-daemon.1.html), not arguments.** It can decide about a grain's key only if that is in the object path.
- **A check of polkit may [wait for a person](https://polkit.pages.freedesktop.org/polkit/eggdbus-interface-org.freedesktop.PolicyKit1.Authority.html)**, much longer than `RouterConfig::plug_timeout`.
- **A front that vouches can impersonate everyone behind it.** Trusting a broker or a proxy with identities is a choice of the operator, made per border.

## Changes to the contracts

```rust
pub struct Credentials {
    pub scheme: Scheme,
    pub presented: Vec<u8>,
    pub vouched: Vouched,
    pub replay_protected: bool,
}

pub enum Vouched {
    Nobody,
    Transport,
    Front(FrontName),
}

pub enum Decision {
    Deny,
    Challenge,
    Permit(KeyRule),
    AskEach,
}
```

1. **`Scheme` is an open name.** The crate of an integration defines its own, and how `presented` is written, so the router names none.
2. **`Vouched` replaces `transport_verified`.** A binding reports a front only once it verified that the request came through it, by a client certificate of the front, a secret header or the connection to the broker or bus itself. It drops what looks like that front's headers from every other request. A plug accepts a scheme only from the fronts it is configured to trust.
3. **Each border has its own plugs, exports and sessions**, by a type parameter: `AuthenticateApi<B>`, `AuthorizeApi<B>`, `SessionsApi<K, B>`. Then user 1000 of a bus is never taken for the subject `1000` of a token, and a border without plugs should not build. The supplied plugs carry the parameter too.
4. **`Resource` also carries the wire names** of the interface and the message, which `Exports` has. Policies outside teatro are written in names.
5. **`AskEach` replaces `Cache` and `RouterConfig::per_message_decisions`.** The router first asks about a message type without a key, and today asks again for each message when the answer was `Cache::Ask`. A plug that prompts a person at both would prompt twice. With `AskEach` it answers the first question without asking anybody, and `Permit` then holds for the session, or for the one message when a key was given. `AskEach` in answer to a question with a key denies.
6. **`Inbound` says whether the caller waits for a person**, and `Context` hands that to the plug. Such a question has a time limit of its own in `RouterConfig`. A plug that needs a person when the caller does not wait answers `Challenge`, which reaches the peer as a refusal of its own.
7. **A message that waits for a person is never asked about again.** When its session closes, authenticates again or drains past the limit, it is refused with that same refusal, since asking again would prompt again.

`LocalBorder` receives `Credentials` instead of a certificate, and asks the same two plugs about every frame, always with the key. No answer is a refusal. `LocalBorderConfig::peers` goes. That costs up to two more calls on the silo per frame, and the edge needs a clock that tells the time since the Unix epoch if its plug reads the dates of certificates.

## Where a decision comes from

| Source                                                | Plug                         |
| ----------------------------------------------------- | ---------------------------- |
| a system in front already decided (D-Bus, broker ACL) | `PermitExported`, proposed   |
| the credential                                        | `GrantsFromSubject`          |
| rules of the border over attributes                   | `RulePolicy`                 |
| an authority that is asked                            | one per authority, as polkit |

`PermitExported` permits what the border exports to the identities it lists, or to every authenticated peer if told so. Nothing chooses it by default, so default deny stays.

## The integrations

- **D-Bus.** Each export appears as an interface and member, with the grain's key in the object path. The session is the sender's unique name, which the [bus itself sets](https://dbus.freedesktop.org/doc/dbus-specification.html), and closes when that name leaves the bus. The plug asks the bus for the user and group ids: the user id is the identity, and the bus name an attribute for polkit. The polkit plug has a table from messages to action ids and denies what is not in it. `ALLOW_INTERACTIVE_AUTHORIZATION` says that the caller waits, and `Challenge` becomes `InteractiveAuthorizationRequired`. It cancels its check at the time limit, as nothing tells it that nobody waits any more.
- **AWS IAM.** The client signs a request for `GetCallerIdentity` and sends it as its credential, as [Vault](https://developer.hashicorp.com/vault/docs/auth/aws) does. The plug sends it to an STS endpoint from its own config, never to one the client names, and only if it asks for that action and nothing else, with a signed header that names this border. It then looks up the groups and gives them as attributes. A role has no groups, so rules match its ARN. The signed request is as good as a bearer token until it expires, so it only travels over TLS.
- **Tokens and certificates.** `TokenAuthenticator` and `CertificateAuthenticator` stay. The HTTP border also takes a client certificate, from TLS or from the [`Client-Cert`](https://www.rfc-editor.org/rfc/rfc9440.html) header of a front. A border takes one scheme; peers with either get a border each.
- **MQTT.** Topics have the form `teatro/<user>/<interface>/<message>/<key>`, and the broker's ACL lets each user write below its own name only, as [`%u`](https://mosquitto.org/man/mosquitto-conf-5.html) does in the ACLs of one common broker. The session is keyed by the user in the topic. Unlike on a link between silos, the border takes nothing it decides by from user properties. It drops retained messages, which would repeat old commands with each subscription, and sends replies only to topics below the user's own name. It acknowledges once a grain took the message.

## Limits

- Plugs see the message and the key, not the payload. A rule about arguments belongs in the grain, which cannot learn who sent the message: item 111 of the [backlog](../backlog.md).
- A broker that vouches may replay what it carried, see [decisions.md](../decisions.md). A message that MQTT delivers twice at QoS 1 is two messages.

To find out before the integration that needs it: whether CloudFront removes forged certificate headers, whether reloading the D-Bus policy affects open connections, and whether the headers a client signed for STS reach the origin through CloudFront.

## Steps

Test first, each step with hostile scenarios that fail before it.

1. **The contracts**, with fake plugs and bindings that stand for a bus, STS and a broker. Start with the type parameter, which nobody has tried. Done when a plug refuses an identity vouched for by the wrong front, two borders of a silo do not share a subject, and one message prompts once.
2. **`LocalBorder` asks the plugs.** Done when the edge of the `cloud-to-things` example runs on them, and a plug without an answer refuses.
3. **The crates**: `teatro-router-certificate`, `teatro-router-token`, `teatro-router-http` and `teatro-router-tonic` leave `teatro-router`, which keeps no features. `AttributeTable` stays, as nothing in it is about certificates. `teatro-postcard` leaves `teatro-core`.
4. **The integrations**, each in a crate of its own once an application needs it.
