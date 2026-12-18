// Pinned 2026-12-17 from github.com/pump-fun/pump-public-docs, idl/{pump,pump_amm}.json.
// Source SHA-256 below. Borsh fields in wire order. Shareholder = public key + u16.

// pump a6c28543705f154d55215f6b12ecebdd1208bde6b68ea3b0dd30021b522a09c7
export const CURVE = '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P';
export const TradeEvent = {
  tag: "bddb7fd34ee661ee",
  fields: [
    'mint:pubkey', 'sol_amount:u64', 'token_amount:u64', 'is_buy:bool',
    'user:pubkey', 'timestamp:i64', 'virtual_sol_reserves:u64', 'virtual_token_reserves:u64',
    'real_sol_reserves:u64', 'real_token_reserves:u64', 'fee_recipient:pubkey', 'fee_basis_points:u64',
    'fee:u64', 'creator:pubkey', 'creator_fee_basis_points:u64', 'creator_fee:u64',
    'track_volume:bool', 'total_unclaimed_tokens:u64', 'total_claimed_tokens:u64', 'current_sol_volume:u64',
    'last_update_timestamp:i64', 'ix_name:string', 'mayhem_mode:bool', 'cashback_fee_basis_points:u64',
    'cashback:u64', 'buyback_fee_basis_points:u64', 'buyback_fee:u64', 'shareholders:shareholders',
    'quote_mint:pubkey', 'quote_amount:u64', 'virtual_quote_reserves:u64', 'real_quote_reserves:u64',
    'holder_rewards_bps:u64', 'holder_rewards:u64', 'creator_fee_unclaimed:u64', 'quote_transfer_fee:u64',
    'block0_fee:u64',
  ],
};
export const CURVE_OTHER = new Set([
  'a4af574a582d213e', '6e7ce262aaff1178', 'f53b46224bb96d5c', '93fa6c78f71d43de', 'e2d6f62107f293e5',
  '4facf631cd5bcee8', '929fbdac925838f4', '7a027f010ebf0caf', '5f72619cd42e9808', 'bde95db95c94ea94',
  '1b72a94ddeeb6376', 'a537817004b3ca28', 'e3bed7ceb0b4a584', '6161d7905d92167c', '86240d48e86582d8',
  '9ba768dcd56cf303', 'a8d884efebb63134', '6fb06d8b316cd5fb', '2e21568600d5d130', '2bbcfa12dd4bbb5f',
  'ed347b25f5fb48d2', '8ecb06207f69bfa2', 'dfc39ff63e308f83', '4af88d45ca511ef7', 'a943276d6686b6e8',
  '43fbb3b6575ca921', '742b4dbd117a482b', 'c57aa77c74515bff', '98c67c7c6af67fbf', 'b6c3892a23cecff7',
  '757be4b6a1a8dcd6',
]);
export const CURVE_TRADES = new Set([
  '66063d1201daebea', 'c2ab1c46684d5b2f', 'e1f7501ed5b38488', '38fc74089edfcd5f', 'b817ee6167c5d33d',
  '07051dc4f5176550', '33e685a4017f83ad', '5df6823ce7e940b2', '1c92de7726c469d5',
]);
export const CURVE_REST = new Set([
  '020e3d8aaa8e0e5f', '6f79153828185ed1', '7d7ed6864de5bc59', '08d960e79068c005', 'd10b7357d5177ccc',
  '253a237ebe35e4c5', '7af3cc415e741d37', '1004471ccc01281b', 'f945a4da9667548a', '1416567bc61cdb84',
  'cf118af204221338', '181ec828051c0777', 'd6904cec5f8b31b4', 'a572670079cef751', 'ffcb134ff444089f',
  '623691610246ad2b', 'ea66c2cb96483ee5', '75e17fca865f4423', '5e06ca73ff60e8b7', 'afaf6d1f0d989bed',
  'ef49f5add1b15442', '9beae792ec9ea21e', '577c34bf3426d6e8', 'bbcb121fceedfe29', 'e19a7516d756f667',
  'df07fd1a51a5daa6', 'b141df2658d19e9b', '44fb955975104780', 'fe94ff70cf8eaaa5', '209a98db8e6cdaa5',
  '3da9bcbf99952a61', '8a60aed93055c5f6', '1beab2349302bb8d', '3e4fa1d3a5aad6d2', '74dc6b53bf2c2049',
  'a1c3dea5e165c03e', '6faca2e87259d58e', '6587bf6809581460', '20f6bf3408c949ba', '0830be07b644b7e5',
  '561fc057a3574fee', '7367e0ffbd5956c3', '1cffe6f0ac6bcbab', '01096fd0641fffa3', 'fbe0ab92a01a71e9',
  '3dafa0f9424288af', 'e3b54ac4d01561d5', 'e1fc4204c723ec10',
]);

// pump_amm b7d8c57a4d9c4dd0109a9ab893052352333252d4eedced10ac091d4d66cab89b
export const SWAP = 'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA';
export const BuyEvent = {
  tag: "67f4521f2cf57777",
  fields: [
    'timestamp:i64', 'base_amount_out:u64', 'max_quote_amount_in:u64', 'user_base_token_reserves:u64',
    'user_quote_token_reserves:u64', 'pool_base_token_reserves:u64', 'pool_quote_token_reserves:u64', 'quote_amount_in:u64',
    'lp_fee_basis_points:u64', 'lp_fee:u64', 'protocol_fee_basis_points:u64', 'protocol_fee:u64',
    'quote_amount_in_with_lp_fee:u64', 'user_quote_amount_in:u64', 'pool:pubkey', 'user:pubkey',
    'user_base_token_account:pubkey', 'user_quote_token_account:pubkey', 'protocol_fee_recipient:pubkey', 'protocol_fee_recipient_token_account:pubkey',
    'coin_creator:pubkey', 'coin_creator_fee_basis_points:u64', 'coin_creator_fee:u64', 'track_volume:bool',
    'total_unclaimed_tokens:u64', 'total_claimed_tokens:u64', 'current_sol_volume:u64', 'last_update_timestamp:i64',
    'min_base_amount_out:u64', 'ix_name:string', 'cashback_fee_basis_points:u64', 'cashback:u64',
    'buyback_fee_basis_points:u64', 'buyback_fee:u64', 'virtual_quote_reserves:i128', 'can_boost:bool',
    'base_supply:u64', 'holder_rewards_bps:u64', 'holder_rewards:u64', 'creator_fee_unclaimed:u64',
  ],
};
export const SellEvent = {
  tag: "3e2f370aa503dc2a",
  fields: [
    'timestamp:i64', 'base_amount_in:u64', 'min_quote_amount_out:u64', 'user_base_token_reserves:u64',
    'user_quote_token_reserves:u64', 'pool_base_token_reserves:u64', 'pool_quote_token_reserves:u64', 'quote_amount_out:u64',
    'lp_fee_basis_points:u64', 'lp_fee:u64', 'protocol_fee_basis_points:u64', 'protocol_fee:u64',
    'quote_amount_out_without_lp_fee:u64', 'user_quote_amount_out:u64', 'pool:pubkey', 'user:pubkey',
    'user_base_token_account:pubkey', 'user_quote_token_account:pubkey', 'protocol_fee_recipient:pubkey', 'protocol_fee_recipient_token_account:pubkey',
    'coin_creator:pubkey', 'coin_creator_fee_basis_points:u64', 'coin_creator_fee:u64', 'cashback_fee_basis_points:u64',
    'cashback:u64', 'buyback_fee_basis_points:u64', 'buyback_fee:u64', 'virtual_quote_reserves:i128',
    'can_boost:bool', 'base_supply:u64', 'holder_rewards_bps:u64', 'holder_rewards:u64',
    'creator_fee_unclaimed:u64',
  ],
};
export const SWAP_OTHER = new Set([
  '2f23a3f9969d937a', '93fa6c78f71d43de', '3f451c16305cc2b9', 'e2d6f62107f293e5', '4facf631cd5bcee8',
  '929fbdac925838f4', 'e8f5c2eeeada3a59', '6b34598137e25116', 'b1310cd2a076a774', '78f83d531f8e6b90',
  '6bfdc14ce4ca1b68', '6161d7905d92167c', 'ae7c4af90451f611', '86240d48e86582d8', 'aadd52c793a5f72e',
  '2bbcfa12dd4bbb5f', 'f2e7eb664163bdd3', '5980f08d5bca4769', '966bc77b7ccf66e4', '82a42461e48287a5',
  'c57aa77c74515bff', 'e198ab57f63f42ea', '98c67c7c6af67fbf', '5a1741233ef4bcd0', '1609851aa02c47c0',
]);
export const SWAP_TRADES = new Set([
  '66063d1201daebea', 'c62e1552b4d9e870', 'c2ab1c46684d5b2f', 'b817ee6167c5d33d', '33e685a4017f83ad',
  '5df6823ce7e940b2',
]);
export const SWAP_REST = new Set([
  '2d3da597680031bd', 'd10b7357d5177ccc', '694406af000723a2', '253a237ebe35e4c5', '1004471ccc01281b',
  'f945a4da9667548a', 'a039592ab58b2b42', 'c9cff3724b6f2fbd', 'e992d18ecf6840bc', 'f223c68952e1f2b6',
  'b9adbb5ad80feee9', 'ea66c2cb96483ee5', '8ce9215e845ac28f', '5e06ca73ff60e8b7', 'd0089f044aaf103a',
  '2b644913e9f66f94', 'e3954c2a8227eacd', 'd295802dbc3a4eaf', '6faca2e87259d58e', '20f6bf3408c949ba',
  '0830be07b644b7e5', '561fc057a3574fee', '75a1a04adf897663', '7367e0ffbd5956c3', '01096fd0641fffa3',
  '8b348655e4e56cf1', '01214eb921432c5c', 'a1b028d53cb8b3e4', 'fbe0ab92a01a71e9', '3dafa0f9424288af',
  '68b867f258976b14', 'b712469c946da122',
]);
