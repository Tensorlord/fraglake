create schema if not exists main.agent;

CREATE OR REPLACE VIEW main.agent.agent_player_round SECURITY DEFINER AS
SELECT * FROM main.evidence_views.v_player_round_combat
