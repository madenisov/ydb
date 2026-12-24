#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>

#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>
#include <ydb/library/testlib/helpers.h>

#define Ctest Cnull

Y_UNIT_TEST_SUITE(NodeDisconnected) {
    Y_UNIT_TEST(BsQueueRetries) {
        ui32 nodeCount = 8;
        TEnvironmentSetup env{{
            .NodeCount = nodeCount,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block
        }};
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(60));

        std::vector<ui32> groups = env.GetGroups();
        // ui32 groupId = groups.front();
        Y_ABORT_UNLESS(groups.size() == 1);
        TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groups.front());

        const ui32 queuesCount = 800'000;
        ui32 orderNumber = 1;

        TVDiskID vdiskId = info->GetVDiskId(orderNumber);
        ui32 badNodeId = info->GetActorId(orderNumber).NodeId();
        ui32 goodNodeId = nodeCount + 1 - badNodeId;
        Y_VERIFY(badNodeId != goodNodeId);

        TActorId edge = env.Runtime->AllocateEdgeActor(goodNodeId);

        std::vector<TActorId> queues;

        for (ui32 i = 0; i < queuesCount; ++i) {
            queues.push_back(env.CreateQueueActor(vdiskId, NKikimrBlobStorage::PutTabletLog, i, goodNodeId));
        }

        ui32 ctr = 0;

        for (const TActorId actorId : queues) {
            env.Runtime->Send(IEventHandle::Create(actorId, edge, NActors::NewEvent<TEvBSQueueResetConnection>()), edge.NodeId());
        }

        env.Sim(TDuration::Seconds(60));

        env.Runtime->StopNode(badNodeId);

        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Type == TEvBlobStorage::TEvVCheckReadiness::EventType) {
                ++ctr;
            }
            return true;
        };

        for (const TActorId actorId : queues) {
            env.Runtime->Send(IEventHandle::Create(actorId, edge, NActors::NewEvent<TEvBSQueueResetConnection>()), edge.NodeId());
            // env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVStatus>(edge, false, TInstant::Max());
        }

        const ui32 simSeconds = 60;

        env.Sim(TDuration::Seconds(simSeconds));
        Cerr << "CTR " << ctr << Endl;

        const ui32 readinessChecksPerQueue = ctr / queuesCount;
        UNIT_ASSERT_LE(readinessChecksPerQueue, simSeconds / 10);
    }
}

Y_UNIT_TEST_SUITE(Backpressure) {
    using NBackpressure::EQueueClientType;
    using NBackpressure::TQueueClientId;

    struct TClient final {
        TQueueClientId ClientId;
        TActorId ActorId;
        ui64 NotificationCount;
        ui64 WindowSize;
    };

    TVector<TClient> InitClients(TEnvironmentSetup& env, TVector<TQueueClientId>& clients) {
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const auto info = env.GetGroupInfo(groups.front());
        const auto vdiskId = info->GetVDiskId(0);
        const auto nodeId = info->GetActorId(0).NodeId();

        TVector<TClient> result;
        for (auto& clientId : clients) {
            result.emplace_back() = TClient{
                .ClientId = clientId,
                .ActorId = env.CreateQueueActor(vdiskId,
                                                NKikimrBlobStorage::PutTabletLog,
                                                clientId,
                                                nodeId),
                .NotificationCount = 0,
                .WindowSize = 0,
            };
        }
        return result;
    }

    auto MakeFilter(TVector<TClient>& clients) {
        return [&clients](ui32, std::unique_ptr<IEventHandle>& ev) {
            TClient* c = nullptr;
            for (auto& client : clients) {
                if (client.ActorId == ev->GetRecipientRewrite()) {
                    c = &client;
                    break;
                }
            }
            if (c == nullptr) {
                return true;
            }

            if (ev->GetTypeRewrite() == TEvBlobStorage::TEvVWindowChange::EventType) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVWindowChange>()->Record;
                UNIT_ASSERT(record.HasWindow() && !record.GetDropConnection());
                c->WindowSize = record.GetWindow().GetMaxWindowSize();
                ++c->NotificationCount;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::TEvVPutResult::EventType) {
                const auto& record = ev->Get<TEvBlobStorage::TEvVPutResult>()->Record;
                UNIT_ASSERT(record.HasMsgQoS() && record.GetMsgQoS().HasWindow());
                c->WindowSize = record.GetMsgQoS().GetWindow().GetMaxWindowSize();
            }
            return true;
        };
    }

    template <bool Wait = true>
    void SendVPut(TEnvironmentSetup& env, TActorId sender, const TQueueClientId& clientId, const TActorId& actorId, TRope data, ui32 msgId) {
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const auto info = env.GetGroupInfo(groups.front());
        const auto vdiskId = info->GetVDiskId(0);
        const auto nodeId = info->GetActorId(0).NodeId();


        const TLogoBlobID blobId(1000, 1, msgId + 1, 0, data.size(), 0, 1);
        auto event = MakeEventUnique<TEvBlobStorage::TEvVPut>(blobId,
                                                                std::move(data),
                                                                vdiskId,
                                                                false,
                                                                nullptr,
                                                                TInstant::Max(),
                                                                NKikimrBlobStorage::TabletLog,
                                                                false);
        auto* qos = event->Record.MutableMsgQoS();
        clientId.Serialize(qos);
        NBackpressure::TMessageId(0, msgId).Serialize(*qos->MutableMsgId());
        env.Runtime->Send(IEventHandle::Create(actorId, sender, event.release()), nodeId);

        if constexpr (Wait) {
            auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(sender, false);
            UNIT_ASSERT(result);
            const auto& record = result->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(record.HasMsgQoS() && record.GetMsgQoS().HasWindow());

            // Deliver all ready messages
            env.Runtime->Sim([&] { return env.Runtime->HasImmediateEvents(); });
        }
    }

    Y_UNIT_TEST(LazyClientGetsNoNotifications) {
        TEnvironmentSetup env{{
            .NodeCount = 2,
            .Erasure = TBlobStorageGroupType::ErasureNone,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) {
                config.WindowCostChangeToRecalculatePercent = 0;
                config.WindowPercentThreshold = 0;
            },
        }};
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));

        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const auto info = env.GetGroupInfo(groups.front());
        const auto nodeId = info->GetActorId(0).NodeId();
        const auto sender = env.Runtime->AllocateEdgeActor(nodeId);

        TVector<TQueueClientId> clientIds;
        for (int i = 0; i < 3; ++i) {
            clientIds.emplace_back(EQueueClientType::DSProxy, i);
        }
        clientIds.front().SetLazyWindowNotify(true);

        auto clients = InitClients(env, clientIds);
        const TRope data(TString(1024, 'x'));

        // Warm up the queue: create all windows and prime notification states.
        for (const auto& client : clients) {
            SendVPut(env, sender, client.ClientId, client.ActorId, data, 0);
        }

        env.Runtime->FilterFunction = MakeFilter(clients);

        for (const auto& client : clients) {
            SendVPut(env, sender, client.ClientId, client.ActorId, data, 1);
        }

        for (ui32 i = 0; i < clients.size(); ++i) {
            // A gossiping actor is notified 2 times by every other actor: once from Push, once from Processed.
            ui32 expectedNotifications = 2 * (clients.size() - 1);
            if (clients[i].ClientId.IsLazyWindowNotify()) {
                expectedNotifications = 0;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(clients[i].NotificationCount, expectedNotifications, "actor# " << i);
        }
    }

    // A call triggers a recalculation, but the lazy client gets no notifications. That may happen a number of times.
    // Once the lazy client performs a call triggering no recalculation, the client gets the fresh-most window anyway.
    Y_UNIT_TEST(LazyGetsTheFreshMostWindowOnRequest) {
        TEnvironmentSetup env{{
            .NodeCount = 2,
            .Erasure = TBlobStorageGroupType::ErasureNone,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) {
                config.WindowCostChangeToRecalculatePercent = 100;
                config.WindowPercentThreshold = 0;
            },
        }};
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));

        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const auto info = env.GetGroupInfo(groups.front());
        const auto nodeId = info->GetActorId(0).NodeId();
        const auto sender = env.Runtime->AllocateEdgeActor(nodeId);

        TVector<TQueueClientId> clientIds;
        for (int i = 0; i < 3; ++i) {
            clientIds.emplace_back(EQueueClientType::DSProxy, i);
        }
        clientIds.front().SetLazyWindowNotify(true);

        auto clients = InitClients(env, clientIds);
        env.Runtime->FilterFunction = MakeFilter(clients);
        const TRope data(TString(1024, 'x'));

        // Send a request on behalf of the lazy client. It gets some window size:
        auto& lazyClient = clients[0];
        SendVPut(env, sender, lazyClient.ClientId, lazyClient.ActorId, data, 0);
        const ui64 lazyClientWindow = lazyClient.WindowSize;

        // Send a request on behalf of the gossiping client. It gets some window size:
        auto& gossipingClient = clients[1];
        SendVPut(env, sender, gossipingClient.ClientId, gossipingClient.ActorId, data, 0);
        const ui64 gossipingClientWindow = gossipingClient.WindowSize;

        // However, the lazy client has to have no notifications, and the window must remain the same:
        UNIT_ASSERT_VALUES_EQUAL_C(lazyClient.NotificationCount, 0, "lazy client got an unexpected notification");
        UNIT_ASSERT_VALUES_EQUAL_C(lazyClient.WindowSize, lazyClientWindow, "lazy client got an unexpected window size");

        // Creating the third window forces recalculation, each window gets shrank from half to a third of the budget.
        auto& newClient = clients[2];
        SendVPut(env, sender, newClient.ClientId, newClient.ActorId, data, 0);
        const ui64 newClientWindowSize = newClient.WindowSize;

        // The lazy client ignores everything:
        UNIT_ASSERT_VALUES_EQUAL_C(lazyClient.NotificationCount, 0, "lazy client got an unexpected notification");
        UNIT_ASSERT_VALUES_EQUAL_C(lazyClient.WindowSize, lazyClientWindow, "lazy client got an unexpected window size");

        // The gossiping client gets a notification and the updated window:
        UNIT_ASSERT_VALUES_EQUAL_C(gossipingClient.NotificationCount, 1, "gossiping client was not notified");
        UNIT_ASSERT_VALUES_EQUAL_C(gossipingClient.WindowSize, newClientWindowSize, "client window size does not equal to the new client window size");
        UNIT_ASSERT_LT(gossipingClient.WindowSize, gossipingClientWindow);

        // Request to the lazy client has to return the fresh-most window to the caller:
        // To ensure the next call to the lazy client causes no recalculation, recall the number of notifications:
        const ui64 gossipingClientNotificationCount = gossipingClient.NotificationCount;
        const ui64 newClientNotificationCount = newClient.NotificationCount;
        SendVPut(env, sender, lazyClient.ClientId, lazyClient.ActorId, data, 1);
        UNIT_ASSERT_EQUAL_C(gossipingClient.NotificationCount, gossipingClientNotificationCount, "an unexpected recalculation occurred");
        UNIT_ASSERT_EQUAL_C(newClient.NotificationCount, newClientNotificationCount, "an unexpected recalculation occurred");

        // No recalculation happened during this call, check the window size:
        UNIT_ASSERT_VALUES_EQUAL_C(lazyClient.NotificationCount, 0, "lazy client got an unexpected notification");
        UNIT_ASSERT_VALUES_EQUAL_C(lazyClient.WindowSize, newClientWindowSize, "lazy client got an unexpected window size");
    }

    Y_UNIT_TEST_TWIN(OverflowSetsWindowSize, lazyNotify) {
        TEnvironmentSetup env{{
            .NodeCount = 1,
            .Erasure = TBlobStorageGroupType::ErasureNone,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) {
                config.SkeletonFrontExtPutTabletLog_TotalCost = 1;
                config.WindowMinLowWatermarkPercent = 100;
                config.WindowMaxLowWatermarkPercent = 100;
                config.WindowCostChangeToRecalculatePercent = 100;
            },
        }};
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));

        const auto info = env.GetGroupInfo(env.GetGroups().front());
        const TActorId vdiskActor = info->GetActorId(0);
        const auto sender = env.Runtime->AllocateEdgeActor(vdiskActor.NodeId());

        TQueueClientId clientId(EQueueClientType::DSProxy, 0);
        clientId.SetLazyWindowNotify(lazyNotify);

        std::unique_ptr<IEventHandle> held;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (!held && ev->Sender == sender && ev->GetTypeRewrite() == TEvBlobStorage::TEvVPut::EventType
                    && ev->Get<TEvBlobStorage::TEvVPut>()->Record.GetMsgQoS().HasInternalMessageId()) {
                // Push has accepted the load; hold the request before the skeleton can process it.
                held = std::move(ev);
                return false;
            }
            return true;
        };

        const TRope data(TString(1024, 'x'));
        SendVPut<false>(env, sender, clientId, vdiskActor, data, 0);

        env.Runtime->Sim([&] { return !held; });

        SendVPut<false>(env, sender, clientId, vdiskActor, data, 1);

        auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(sender, false);
        UNIT_ASSERT(result);
        const auto& record = result->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::TRYLATER_SIZE);
        UNIT_ASSERT(record.HasMsgQoS() && record.GetMsgQoS().HasWindow());
    }
}
