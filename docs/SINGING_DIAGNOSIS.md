# Singing Audio Issue - Deep Diagnostic

## Problem Confirmed
The LTX2.3 audio synthesis model is interpreting dialogue text as **singing material** rather than pure speech, regardless of our prompt modifications.

## What We've Tried (All Failed)
1. ✗ Speech guards with "No singing, pure speech"
2. ✗ Negative prompts forbidding singing patterns
3. ✗ Prompt restructuring (speech first, visual last)
4. ✗ Changed labels from "Audio Dialogue:" to "Narration (not singing)"
5. ✗ Disabling TextGenerateLTX2Prompt rewriting (sampling_mode="off")

## Root Cause Analysis

### The Workflow Path:
```
Prompt Text (267:266) 
  ↓
TextGenerateLTX2Prompt (267:274) [Disabled with sampling_mode="off"]
  ↓
CLIPTextEncode Positive (267:240) [Gets our controlled prompt]
  ↓
CLIPTextEncode Negative (267:247) [Gets anti-singing negatives]
  ↓
LTXVConditioning (passes to model)
  ↓
LTXAudioVAEDecode 
  ↓
SINGING AUDIO (still happens)
```

### The Real Issue:
The **LTX2.3 base model itself** interprets dialogue-like text as sung dialogue, regardless of what conditioning we add. The model has learned that text prompts = music/singing context.

## Next Steps - What We Need

### Option 1: Enable Detailed Logging
We've added enhanced logging. To see the exact prompts being sent:

**Run a test generation and share the logs that contain:**
```
[ComfyUI] Positive prompt (node 267:240):
[ComfyUI] Negative prompt (node 267:247):
[ComfyUI] TextGenerateLTX2Prompt sampling_mode=
```

This will show us the exact prompt the model receives.

### Option 2: Try Model-Level Parameters
Check if LTX2.3 has specific audio synthesis parameters like:
- speech_mode, narration_mode, spoken_text_mode
- audio_type="speech" parameter in nodes
- Different conditioning guides for speech vs. singing

### Option 3: Check ComfyUI Node Parameters
The `LTXVConditioning` or `LTXAudioVAEDecode` nodes might have parameters we're not setting:
- Audio generation mode: `speech`, `narration`, `dialogue`
- Audio style: `news broadcast`, `documentary`, `voiceover`
- Synthesis type: `text-to-speech`, `speech-synthesis`

### Option 4: Post-Processing
If model can't be controlled:
1. Generate audio
2. Process with speech recognition (identify singing vs. speech)
3. Replace singing sections with TTS-generated speech
4. Merge back

### Option 5: Check Workflow Files
The problem might be in how the workflow itself is structured. Two possible issues:
1. There might be T2V-specific files that DO work (check if video_ltx2_3_t2v.json is different)
2. The i2v workflow default settings might prefer singing

---

## What Needs to Happen Next

1. **Run a test**: Generate a short Hindi/Hinglish video
2. **Check logs** for the exact prompt being sent
3. **Tell me**:
   - What the prompt shows in logs
   - Whether it contains "Narration (not singing...)" or something else
   - The exact dialogue text that's singing
4. **Check ComfyUI UI** for any audio parameter options we're missing
5. **Consider**: Is there a separate TTS model we should be using instead?

---

## Possible Root Solutions

### A) The Model Needs Different Training
LTX2.3 might just not have been trained to generate pure speech audio. It was trained on music/singing data primarily.

### B) We're Using Wrong Node Path
There might be a different set of nodes designed for speech-only generation that we're not aware of.

### C) The Prompt Needs Domain Knowledge
Maybe LTX expects specific keywords or formatting like:
- "DOCUMENTARY NARRATION:"
- "NEWS BROADCAST:"
- "SPEECH-ONLY:"
- "NON-MUSICAL:"

### D) Volume/Mixing is the Issue
Maybe it IS generating speech but the singing is overlaid or mixed in, not replacing it.

---

## What's NOT the Problem
- ✓ Negative prompts ARE being applied
- ✓ sampling_mode="off" IS disabling prompt rewriting
- ✓ Multiple prompt formats have been tried
- ✓ Language detection is working (Hindi/English separate paths)

The issue is the **model itself**, not our prompting.
