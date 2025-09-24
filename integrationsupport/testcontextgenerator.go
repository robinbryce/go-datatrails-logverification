package integrationsupport

// func (c *TestContext[E, F]) GenerateLeaf(
// 	base, i uint64) mmrtesting.AddLeafArgs {
// 	content := c.Factory.GenerateNextLeafContent(c.Opts.LogID)
// 	return
//
// 	id, err := c.G.NextID()
// 	require.NoError(c.T, err)
// 	c.Cfg.LeafHasher.Reset()
// 	err = c.Cfg.LeafHasher.HashLeafContent(content)
// 	require.Nil(c.T, err)
//
// 	return mmrtesting.AddLeafArgs{
// 		ID:    id,
// 		AppID: []byte(ev.GetIdentity()),
// 		Value: c.Cfg.LeafHasher.Sum(nil),
// 		LogID: c.Opts.LogID,
// 	}
// }
//
