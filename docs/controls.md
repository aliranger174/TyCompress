# Per-video encoding controls

After a video has been inspected, its draft controls let you choose the encoding plan before pressing **Compress**. Nothing is encoded until you confirm.

## Quality and frame rate

Quality mode uses CRF 23 by default. Choose CRF 18, 23, or 28 from the buttons, or enter any whole number from 0 to 51 with **Custom CRF**. Lower CRF values generally preserve more visual detail; CRF does not guarantee a particular output size. In maximum-size mode, the selected size cap controls the video bitrate, so CRF is retained for when you switch back to quality mode but is not used for that encode.

The frame-rate controls keep the source cadence by default or convert it to fixed 24, 30, or 60 fps. The custom FPS prompt accepts only those three supported values. The selected rate is applied in both passes of maximum-size encoding and checked against the output probe before delivery.

## Trimming

Choose **Set trim** and reply to the prompt with exactly two timestamps, start then end, separated by a space. Timestamps can be seconds or `HH:MM:SS[.fraction]`; for example, `00:00:03 00:00:12.5`. Both values must parse, the end must be later than the start, and the end cannot exceed the source duration. The draft summary shows the selected range and effective duration. **Clear trim** restores the full source.

The selected segment is applied during encoding and used to calculate the target-size bitrate budget. Invalid replies leave the draft settings unchanged so you can correct the input or cancel the draft.

## Validation and compatibility

CRF input is limited to a short integer from 0 through 51. Fixed FPS is an enum of 24, 30, or 60 fps rather than an arbitrary FFmpeg expression. Trim input is limited to 64 bytes and exactly two timestamps; the resulting trim is checked against the probed duration at input, encode planning, and output verification.

The optional frame-rate setting defaults to source timing when older saved settings are loaded, so adding this control does not invalidate existing settings records.
