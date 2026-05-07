#pragma once

// Forward declarations of non-template public types. The template types
// (``Publisher<T>``, ``ServiceClient<Req,Rep>``, ``ServiceServer<Req,Rep>``)
// are constrained by the ``Serializable`` concept and cannot be forward
// declared without including the full header.

namespace dds_ipc {

class Participant;
class CallbackGroup;
class Subscription;
class BasicPublisher;
class BasicServiceClient;
class BasicServiceServer;

}  // namespace dds_ipc
