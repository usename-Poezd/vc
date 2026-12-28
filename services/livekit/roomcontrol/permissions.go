package roomcontrol

// MediaPermissions permits voluntary publication, never device activation.
type MediaPermissions struct {
	Microphone bool `json:"microphone"`
	Camera     bool `json:"camera"`
	Screen     bool `json:"screen"`
}

func (p MediaPermissions) wire() *WireRights {
	return &WireRights{Microphone: p.Microphone, Camera: p.Camera, Screen: p.Screen}
}

func rights(w *WireRights) MediaPermissions {
	return MediaPermissions{Microphone: w.GetMicrophone(), Camera: w.GetCamera(), Screen: w.GetScreen()}
}

func (p MediaPermissions) without(denied MediaPermissions) MediaPermissions {
	return MediaPermissions{
		Microphone: p.Microphone && !denied.Microphone,
		Camera:     p.Camera && !denied.Camera,
		Screen:     p.Screen && !denied.Screen,
	}
}

// set records even an ineffective denial: it must survive a later manual join.
func (p *MediaPermissions) set(source string, allowed bool) bool {
	var current *bool
	switch source {
	case "microphone":
		current = &p.Microphone
	case "camera":
		current = &p.Camera
	case "screen":
		current = &p.Screen
	default:
		return false
	}
	changed := *current != allowed
	*current = allowed
	return changed
}
