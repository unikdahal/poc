package np.abhyas

import android.graphics.Paint
import android.view.Gravity
import android.view.HapticFeedbackConstants
import android.view.View
import android.widget.LinearLayout
import android.widget.TextView
import android.os.SystemClock
import android.transition.AutoTransition
import android.transition.TransitionManager

private fun MainActivity.sessionBar(s:Session) {
    val marks=if(s.mock)s.flags else p.saved
    val marked=s.id in marks
    top.setBackgroundColor(colors.surface)
    top.pad(16,8)
    top.box(true) {
        box(true,weight=1f) {
            minimumHeight=dp(48)
            icon(17,colors.soft,20)
            space(5)
            label("Exit",14,colors.soft,true,weight=1f)
            contentDescription="Exit and save position"
            tap{mainTab(if(s.mock)3 else 0)}
        }
        if(s.mock)clock=label(timeLeft(s),18,colors.ink,true,weight=1.3f,center=true)
        else label("${s.index+1} / ${s.ids.size}",16,colors.ink,true,weight=1f,center=true)
        box(true,weight=1f) {
            gravity=Gravity.END or Gravity.CENTER_VERTICAL;minimumHeight=dp(48)
            val text=if(s.mock){if(marked)"Flagged" else "Flag"}else{if(marked)"Saved" else "Save"}
            val tint=if(marked)colors.teal else colors.soft
            icon(if(s.mock)9 else 7,tint,19)
            space(6)
            label(text,14,tint,true).layoutParams.width=-2
            isSelected=marked;contentDescription=text
            tap{
                if(s.canAnswer(now)){
                    if(!marks.add(s.id))marks.remove(s.id)
                    save();redraw()
                }
            }
        }
    }
    if(s.mock || s.ids.size>15)top.track(100*(s.index+1)/s.ids.size,gap=3)
    else top.box(true,gap=3){
        s.ids.forEachIndexed {i,id->
            val tint=when {
                id in s.unsure->colors.apricot
                id in s.picks->if(s.picks[id]==0)colors.green else colors.red
                i==s.index->colors.primary
                else->colors.line
            }
            if(i>0)space(4)
            addView(View(context).apply{background=shape(tint,0,6)},LinearLayout.LayoutParams(0,dp(5),1f))
        }
    }
}

private fun MainActivity.studyTools(s:Session,c:Card,done:Boolean) {
    body.box(true) {
        val tag=when {
            s.mock->"Question ${s.index+1} of ${s.ids.size}"
            s.flash->"Recall   /   ${c.topic}"
            else->"${c.kind}   /   ${c.topic}"
        }
        box(weight=1f){
            label(tag,13,colors.teal,true).apply{
                layoutParams.width=-2;background=shape(colors.wash,0,10);pad(10,7)
            }
        }
        if(!done && !s.mock && !s.flash){
            box(true) {
                layoutParams.width=-2;minimumHeight=dp(48)
                icon(18,colors.amber,19)
                space(5)
                label(if(c.id in s.hints)"Hint used" else "Get a hint",14,colors.amber,true).layoutParams.width=-2
                tap{if(s.hints.add(c.id)){save();redraw()}else toast("This answer will be marked as assisted.")}
            }
        }
        actionIcon(this,8,"Open scratchpad"){scratch(c)}
    }
}

private fun MainActivity.choicesFor(c:Card,s:Session,updateActions:()->Unit) {
    val styles=mutableListOf<()->Unit>()
    val clear=TextView(this)
    val eliminated=s.eliminated.getOrPut(c.id){mutableSetOf()}
    fun selected()=if(s.mock)s.picks[c.id] else s.draft
    fun change(value:Int?) {
        if(!s.canAnswer(now))return
        if(s.mock) {
            if(value==null)s.picks.remove(c.id) else s.picks[c.id]=value
        } else s.draft=value
        styles.forEach {it()}
        clear.visibility=if(s.mock && value!=null)View.VISIBLE else View.GONE
        updateActions()
        save()
    }
    body.kicker(if(s.mock)"Choose one answer" else "Select your answer",22)
    s.order().forEachIndexed {i,k->
        val letter=('A'+i).toString()
        val text=c.answers[k].text
        body.box(true,pad=13,gap=10) {
            minimumHeight=dp(62)
            val badge=label(letter,15,colors.soft,true,center=true).apply {
                layoutParams.width=dp(36);minHeight=dp(36)
            }
            space(13)
            val answer=label(text,17,weight=1f)
            val mark=box {layoutParams.width=-2;icon(16,colors.teal,19)}
            val style:()->Unit={
                val chosen=selected()==k
                val crossed=k in eliminated
                isSelected=chosen
                background=shape(if(chosen)colors.wash else colors.surface,if(chosen)colors.teal else colors.line,17)
                badge.background=shape(if(chosen)colors.primary else colors.paper,0,12)
                badge.setTextColor(if(chosen)colors.onPrimary else colors.soft)
                answer.setTextColor(when{crossed->colors.soft;chosen->colors.teal;else->colors.ink})
                answer.paintFlags=if(crossed)answer.paintFlags or Paint.STRIKE_THRU_TEXT_FLAG
                    else answer.paintFlags and Paint.STRIKE_THRU_TEXT_FLAG.inv()
                mark.visibility=if(chosen)View.VISIBLE else View.INVISIBLE
                contentDescription="$letter. $text. "+when {
                    chosen->"Selected"
                    crossed->"Eliminated. Tap to restore."
                    else->"Hold to eliminate."
                }
            }
            styles.add(style);style()
            isFocusable=true
            setOnLongClickListener {
                if(s.canAnswer(now) && selected()!=k){
                    if(!eliminated.add(k))eliminated.remove(k)
                    style();save()
                }
                true
            }
            setOnClickListener {
                if(s.canAnswer(now)){
                    if(eliminated.remove(k)){style();save()}
                    else {
                        performHapticFeedback(HapticFeedbackConstants.KEYBOARD_TAP)
                        change(if(selected()==k && !s.mock)null else k)
                    }
                }
            }
        }
    }
    body.label("Hold an option to cross it out",13,colors.soft,gap=14,center=true)
    if(s.mock) {
        clear.apply {
            text="Clear answer";setTextColor(colors.teal);typeface=strongFace
            gravity=Gravity.CENTER;minHeight=dp(48)
            visibility=if(selected()==null)View.GONE else View.VISIBLE
            tap{change(null)}
        }
        body.addView(clear,LinearLayout.LayoutParams(-1,-2))
    }
}

internal fun MainActivity.explained(c:Card,s:Session,live:Boolean) {
    val k=s.picks[c.id]
    val right=k==0
    val revealed=k==null || k<0
    val unsure=c.id in s.unsure || c.id in s.flags
    val tone=when{revealed->colors.teal;right->colors.green;else->colors.red}
    val title=when {
        k==null->"Left blank"
        revealed->"Let’s work it out"
        right && unsure->"Correct · review again"
        right->"Correct"
        else->"Incorrect"
    }
    val order=(0..3).shuffled(kotlin.random.Random(s.seed xor c.id.hashCode().toLong()))
    body.box(fill=colors.mint,pad=16,gap=16){
        box(true){
            icon(16,colors.green,20);space(7)
            label(if(right)title else "Correct answer",14,colors.green,true,weight=1f)
        }
        label(c.answers[0].text,21,bold=true,gap=8)
        label(c.answers[0].why,16,gap=6)
    }
    if(!right && !revealed)body.box(fill=colors.blush,pad=15,gap=9){
        label("Your answer    ·    ${c.answers[k!!].text}",15,tone,true)
        label(c.answers[k].why,15,gap=5)
        c.answers[k].cue?.let{label("When this fits",13,colors.red,true,gap=9);label(it,14,gap=3)}
    }
    body.box(fill=colors.surface,pad=16,gap=10){
        box(true){
            icon(18,colors.amber,19);space(8)
            label(if(revealed)title else "Key idea",15,colors.ink,true,weight=1f)
        }
        label(c.note,16,gap=8)
        if(live)label("Next review   ·   ${date(p.records.getValue(c.id).due)}",13,colors.teal,true,10)
    }
    if(!right || unsure) {
        if(c.kind=="Challenge")body.tile("See a worked example",study.bank.topics.getValue(c.topic).workshop.name){
            workshop(listOf(c.topic),light=true)
        }
        classify(c)
    }
    body.kicker("Why the others don't fit")
    order.filter{it!=0 && it!=k}.forEach {i->
        val a=c.answers[i]
        body.box(fill=colors.surface,pad=14,gap=8) {
            val toggle=box(true) {
                label(a.text,15,bold=true,weight=1f)
                icon(22,colors.soft,17)
            }
            val more=box {
                label(a.why,15,gap=8)
                a.cue?.let{label("When this fits",13,colors.teal,true,gap=9);label(it,14,colors.soft,gap=4)}
                visibility=View.GONE
            }
            minimumHeight=dp(52)
            tap{
                TransitionManager.beginDelayedTransition(this,AutoTransition().setDuration(130))
                val expand=more.visibility!=View.VISIBLE
                more.visibility=if(expand)View.VISIBLE else View.GONE
                toggle.getChildAt(1).rotation=if(expand)180f else 0f
                isSelected=expand
            }
        }
    }
    p.notes[c.id]?.let {body.tile("Your memory cue",it)}
    body.button(if(c.id in p.notes)"Edit memory cue" else "Write a memory cue",false){note(c)}
    caption("Question ID  ·  ${c.id}")
}

internal fun MainActivity.play(s:Session) {
    var revealed=false
    var current=s.index
    open {
        if(current!=s.index){revealed=false;current=s.index}
        val c=study.byId.getValue(s.id)
        activeMode=if(s.mock)"exam" else "practice"
        val done=!s.mock && s.id in s.picks
        if(!done){timing=s;timedId=s.id;since=SystemClock.elapsedRealtime()}
        val hidden=(p.conceal || s.flash) && !s.mock && !done && !revealed && s.draft==null
        sessionBar(s)
        studyTools(s,c,done)
        prompt(c)
        visual(c)
        if(c.id in s.hints && !done)body.box(fill=colors.honey,pad=15,gap=12){
            label("Hint   ·   Assisted attempt",14,colors.amber,true)
            label(c.note,15,gap=6)
        }
        fun move(i:Int) {account();s.index=i;s.draft=null;save();render()}
        fun grade(k:Int,unsure:Boolean) {
            if(s.id in s.picks)return
            account()
            s.picks[s.id]=k;s.draft=null
            val assisted=unsure || s.id in s.hints
            if(assisted)s.unsure.add(s.id)
            p.grade(s.id,k,assisted,now);save();render()
        }
        foot.pad(16,11)
        fun actions() {
            foot.removeAllViews()
            val pick=s.draft
            when {
                s.mock->foot.box(true) {
                    button("Grid",false,1f,0){grid(s)}
                    space(7)
                    if(s.index>0){button("Previous",false,1.25f,0){move(s.index-1)};space(7)}
                    button(if(s.index==s.ids.lastIndex)"Submit" else "Next",true,1.15f,0){
                        if(s.index==s.ids.lastIndex)submitDialog(s) else move(s.index+1)
                    }
                }
                done->foot.button(if(s.index==s.ids.lastIndex)"See results" else "Next question   →",gap=0) {
                    if(s.index==s.ids.lastIndex)finishSet(s) else move(s.index+1)
                }
                hidden->foot.button(if(s.flash)"Turn card over" else "Reveal choices",gap=0){revealed=true;render()}
                s.flash->foot.box(true) {
                    button("Missed it",false,1f,0){grade(-1,true)};space()
                    button("Recalled",true,1f,0){grade(0,false)}
                }
                pick==null->foot.button("I don’t know  ·  Teach me",false,gap=0){grade(-1,true)}
                else->foot.box(true) {
                    button("I’m unsure",false,1f,0){grade(pick,true)};space()
                    button("Check answer",true,1.3f,0){grade(pick,false)}
                }
            }
        }
        when {
            done->explained(c,s,true)
            hidden->body.box(fill=colors.lilac,pad=22,gap=24){
                icon(13,colors.violet,30)
                label("Try to recall it",18,colors.violet,true,gap=13,center=true)
                label("Say the answer to yourself, then check it below.",15,colors.ink,gap=7,center=true)
            }
            s.flash->body.box(fill=colors.mint,pad=18,gap=18){
                label(c.answers.first().text,22,colors.green,true)
                label(c.answers.first().why,16,gap=8)
                label(c.note,15,colors.soft,gap=10)
            }
            else->choicesFor(c,s){if(!s.mock)actions()}
        }
        actions()
    }
}
