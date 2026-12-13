package component

// Factory is the base factory contract shared by every component category,
// mirroring component.Factory. Category factories embed it and add a Create*
// method.
type Factory interface {
	// Type returns the component type this factory produces.
	Type() Type
	// CreateDefaultConfig returns a fresh, fully-defaulted config value that the
	// config is decoded into.
	CreateDefaultConfig() Config
}
