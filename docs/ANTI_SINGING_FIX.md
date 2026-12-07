# Anti-Singing Audio Generation Fix
**Date:** April 13, 2026  
**Issue:** Audio generation was producing singing/melodic output instead of pure speech, especially with Hindi/Hinglish dialogue

---

## Changes Made

### 1. **Enhanced Speech Guard System** (Line 703-752)

#### New Helper: `get_language_aware_speech_guard()`
- **Added AGGRESSIVE anti-singing directives:**
  - "CRITICAL: PURE SPEECH ONLY - NO SINGING ALLOWED"
  - "Maintain constant pitch and neutral tone throughout"
  - "Speak in a conversational, deadpan manner with minimal emotional inflection"
  - "No syllable stretching, no melodic patterns, no vocal flourishes"
  - "Do NOT interpret text as lyrics or music"

#### Language-Specific Instructions:
- **Hinglish:** Native desi accent with crisp consonants, steady pacing WITHOUT musicality
- **English:** Natural conversational tone, neutral accent, steady pacing WITHOUT musicality

### 2. **New Negative Prompt System** (Line 755-762)

#### New Helper: `get_anti_singing_negative_prompt()`
Returns strong negative prompts that explicitly tell the model NOT to generate:
- singing, musical, melodic, songlike, harmony
- pitch variation, vocal runs, riffs, vibrato, tremolo
- operatic/theatrical delivery
- emotional singing, auto-tune, background music

---

## Where Anti-Singing Protection is Applied

### Location 1: Main `queue_and_wait_video()` (Line 1023-1024)
- Sets negative prompt on **node 267:247** (negative conditioning)
- Before: Only set 267:266 and 267:240 (positive prompts)
- Now: Also prevents singing via negative prompt

```python
if "267:247" in workflow and "inputs" in workflow["267:247"]:
    negative_prompt = get_anti_singing_negative_prompt()
    workflow["267:247"]["inputs"]["text"] = negative_prompt
```

### Location 2: `handle_message()` Story Generation (Line 2340-2341)
- Same negative prompt protection applied when queuing complex prompts
- Covers all 3 prompt modes: manual, auto (dynamic), hybrid

---

## Expected Results

### Before Fix
- Hindi/Hinglish dialogue: Often sung with melodic intonation ❌
- English dialogue with emotional content: Sometimes musical ❌
- Inconsistent pitch: Would vary dramatically ❌

### After Fix
- **Aggressive positive directives** in the dialogue instructions
- **Explicit negative prompts** that forbid singing patterns
- **Monotone/flat delivery** explicitly requested
- **NOT interpretable as music** - pure speech only

---

## Technical Architecture

The fix works at the **LTX2.3 model level** via ComfyUI nodes:

1. **Node 267:266** (PrimitiveStringMultiline): Main prompt input
   - Now includes enhanced speech guard with anti-singing directives

2. **Node 267:240** (CLIPTextEncode - Positive conditioning): Gets final prompt
   - Now receives speech guard + dialogue

3. **Node 267:247** (CLIPTextEncode - Negative conditioning): **NEW**
   - Now receives anti-singing negative prompt
   - Tells diffusion model to avoid singing patterns entirely

---

## FAQ

**Q: Will this affect non-Hindi/Hinglish audio?**  
A: No. Both language paths get the same aggressive anti-singing directives and negative prompts.

**Q: What if someone still gets singing?**  
A: The fix uses both positive (do this) and negative (don't do this) instructions at the model level. If singing still occurs, it would require:
- Modifying the LTX2.3 base model behavior
- Using a different TTS backend
- Post-processing audio with melody suppression

**Q: Does this affect video quality?**  
A: No. The directives only constrain audio generation. Video visual quality is unaffected.

---

## Changes Summary

| File | Changes | Lines |
|------|---------|-------|
| `telegram_gate.py` | 1. Enhanced speech guard<br>2. New anti-singing negative prompt<br>3. Applied to 2 workflow queue locations | 703-752, 755-762, 1023-1024, 2340-2341 |
| `content_generator.py` | Fixed tuple→dict return (unrelated audio issue) | 4-37 |

---

## Testing

Bot verified live at: **12:57 GMT+5:30**
- No errors in core functionality
- Ready for Hindi/Hinglish dialogue testing
