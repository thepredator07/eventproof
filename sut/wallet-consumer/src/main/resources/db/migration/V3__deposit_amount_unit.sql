-- How DEPOSIT amounts are interpreted. 'cents' is correct. 'dollars' multiplies every deposit by 100:
-- the bad config deploy of scenario S8.
INSERT INTO app_config (key, value) VALUES ('deposit_amount_unit', 'cents') ON CONFLICT DO NOTHING;
