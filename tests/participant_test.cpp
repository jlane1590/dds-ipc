#include <memory>

#include <gtest/gtest.h>

#include "dds_ipc/error.h"
#include "dds_ipc/participant.h"

TEST(ParticipantTest, CreateAndDestroy) {
    dds_ipc::ParticipantConfig cfg;
    cfg.domain_id = 0;
    cfg.transport = dds_ipc::Transport::SharedMemory;
    cfg.participant_name = "dds_ipc_test_participant";

    std::unique_ptr<dds_ipc::Participant> participant;
    ASSERT_EQ(dds_ipc::Participant::create(cfg, participant), dds_ipc::Error::Ok);
    ASSERT_NE(participant.get(), nullptr);

    auto& g = participant->default_group();
    EXPECT_NE(g.native_impl(), nullptr);

    participant.reset();
}

TEST(ParticipantTest, AdditionalCallbackGroups) {
    dds_ipc::ParticipantConfig cfg;
    cfg.domain_id = 0;
    cfg.participant_name = "dds_ipc_test_participant_groups";
    std::unique_ptr<dds_ipc::Participant> participant;
    ASSERT_EQ(dds_ipc::Participant::create(cfg, participant), dds_ipc::Error::Ok);

    dds_ipc::CallbackGroup* g1 = nullptr;
    dds_ipc::CallbackGroup* g2 = nullptr;
    ASSERT_EQ(participant->create_callback_group(g1), dds_ipc::Error::Ok);
    ASSERT_EQ(participant->create_callback_group(g2), dds_ipc::Error::Ok);

    ASSERT_NE(g1, nullptr);
    ASSERT_NE(g2, nullptr);
    EXPECT_NE(g1, g2);
    EXPECT_NE(&participant->default_group(), g1);
    EXPECT_NE(&participant->default_group(), g2);
}
