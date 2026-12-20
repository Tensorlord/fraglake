create schema if not exists agent;

CREATE OR REPLACE VIEW agent.agent_player_round AS
SELECT * FROM evidence_views.v_player_round_combat
