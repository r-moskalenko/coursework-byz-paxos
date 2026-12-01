# Byzantine Paxos (single decree) in Kotlin + gRPC

Agrees on one `int` value among replicas, while up to **f** acceptors are Byzantine
(they may crash, lie, or send different messages to different nodes) and any proposer may
be Byzantine too.

## Model

| | |
|---|---|
| Acceptors | N ≥ 3f + 1 (checked at start-up) |
| Quorum | Q = ⌈(N + f + 1) / 2⌉, which is 2f + 1 when N = 3f + 1. Two quorums share ≥ f + 1 acceptors, so at least one correct one. |
| Authentication | Each node has an Ed25519 key pair. Every protocol message is signed, and receivers check the signature **and** that the sender has the right role. Since messages are signed, they can be forwarded as proof. |
| Persistence | Acceptors fsync their state (promise, last echo, last vote) before replying. |

## Protocol

1. **1a Prepare(b)**: proposer → acceptors. The ballot `b = (round, proposerId)` must belong to the signer.
2. **1b Promise(b, lastVote)**: acceptor → proposer. `lastVote` is the acceptor's highest
   **certificate**, meaning Q signed `Echo` messages for one (ballot, value).
3. **2a Accept(b, v, promises)**: proposer → acceptors. It carries Q signed promises. Each acceptor
   checks for itself that `v` equals the value of the highest certificate among them (any value if
   there is none). A lying proposer can't override a chosen value, and a lying acceptor can't forge a
   certificate, since that needs Q signatures. A lying acceptor can only hide its own certificate,
   and the overlap of quorums guarantees that a correct acceptor still reports it.
4. **2av Echo(b, v)**: acceptor → all acceptors. A correct acceptor echoes at most once per ballot.
   An acceptor votes only after it sees **Q matching echoes**, so a leader that sends different
   values to different acceptors can't get two values voted in the same ballot.
5. **2b Accepted(b, v)**: acceptor → learners. A learner **decides** when it has Q matching signed votes.
   It serves the decision together with those Q votes, and proposers and the client check that proof
   instead of trusting the learner.

Liveness and leader change: a proposer retries with a higher ballot after rejections or a timeout,
with random backoff. The client tries the next proposer when one is down or misbehaving.

## Layout

```
Common/            bpaxos.proto, ProposalNumber, Crypto, ClusterConfig, Signer/Verifier, ProofChecker, Transport, KeyGen
Acceptor/          service/AcceptorService.kt (logic), acceptor/AcceptorStateStore.kt, grpc/AcceptorGrpcService.kt
Proposer/          service/ProposerService.kt, grpc/ProposerGrpcService.kt
Learner/           service/LearnerService.kt, grpc/LearnerGrpcService.kt
Client/            client/ClientApplication.kt
IntegrationTests/  whole clusters in one JVM, with crashed, Byzantine and equivocating nodes
```

## Build, test, run

Requires JDK 17+ and Maven.

```bash
mvn install                    # builds everything and runs the tests
./run-cluster.sh               # 4 acceptors, 2 proposers, 1 learner, then one client request
./run-cluster.sh 4             # same, with acceptor 4 Byzantine
VALUE=7 ./run-cluster.sh       # propose a specific value
```

Logs go to `logs/` and acceptor state goes to `data/`. Delete `data/` to start a fresh instance,
because the protocol decides exactly one value.

To run nodes by hand:

```bash
java -jar Common/target/Common-1.0-SNAPSHOT-all.jar cluster.properties          # generate keys
java -jar Acceptor/target/Acceptor-1.0-SNAPSHOT-all.jar --config cluster.properties --id 1 [--fault NONE|SILENT|BYZANTINE]
java -jar Proposer/target/Proposer-1.0-SNAPSHOT-all.jar --config cluster.properties --id 101 [--fault NONE|EQUIVOCATE]
java -jar Learner/target/Learner-1.0-SNAPSHOT-all.jar   --config cluster.properties --id 201
java -jar Client/target/Client-1.0-SNAPSHOT-all.jar     --config cluster.properties --value 42
```

## Limits

- Single decree (one value). Multi-Paxos would run one instance per log slot.
- Keys are generated into one folder for convenience. In a real deployment each node keeps only its own `.key`.
- Channels are plaintext. Signatures give authentication and integrity, and TLS would add confidentiality.
- Learners are trusted only to relay. A Byzantine learner can withhold a decision but can't fake one.
