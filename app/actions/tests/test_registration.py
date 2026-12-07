import pytest

from app.services.self_registration import register_integration_in_gundi


@pytest.mark.asyncio
async def test_playback_action_is_not_registered(mocker, mock_gundi_client_v2):
    # Playback is triggered internally by pull_observations with its config
    # passed in, so it must stay out of Gundi (and out of the portal forms).
    mocker.patch("app.services.self_registration.INTEGRATION_TYPE_SLUG", "protrack")

    await register_integration_in_gundi(gundi_client=mock_gundi_client_v2)

    registered = mock_gundi_client_v2.register_integration_type.call_args.args[0]
    action_ids = [action["value"] for action in registered["actions"]]
    assert "playback" not in action_ids
    assert set(action_ids) == {"auth", "pull_observations"}
