package np.abhyas

import android.widget.*
import java.time.format.DateTimeFormatter
import java.util.Locale

internal fun MainActivity.streak()=generateSequence(if((p.daily[today.toString()]?:0)>0)today else today.minusDays(1)){it.minusDays(1)}
    .takeWhile { (p.daily[it.toString()]?:0)>0 }.count()

internal fun MainActivity.home() {
    val due=study.due(now)
    val answers=p.daily[today.toString()]?:0
    val hits=p.dailyHits[today.toString()]?:0
    val task=roadmap[day-1]
    val topics=(task as? PlanDay.Chapter)?.topics.orEmpty()
    val date=today.format(DateTimeFormatter.ofPattern("EEE, d MMM",Locale.ENGLISH))
    body.box(true) {
        addView(ImageView(context).apply {
            setImageResource(R.drawable.ic_abhyas)
            background=shape(colors.pine,0,13)
            scaleType=ImageView.ScaleType.CENTER_CROP
            scaleX=1.0f
        },dp(40),dp(40))
        space(10)
        box(weight=1f) {
            label("Abhyas",23,bold=true)
            label("NEC Computer Engineering",12,colors.soft,gap=1)
        }
        box(true,pad=6) {
            layoutParams.width=-2
            minimumHeight=dp(48)
            val days=streak()
            icon(34,colors.amber,21)
            space(3)
            label("$days",16,colors.ink,true).layoutParams.width=-2
            contentDescription="$days day streak. View progress"
            tap{mainTab(4)}
        }
        actionIcon(this,5,"Settings"){open{settings()}}
    }
    val exam=p.exam
    if(exam!=null) {
        body.box(true,colors.blush,pad=15,gap=12) {
            symbol(this,19,4)
            space(10)
            box(weight=1f) {
                label("Resume paper",16,colors.red,true)
                label("${exam.answered} of ${exam.ids.size} answered",13,colors.soft,gap=3)
            }
            clock=label(timeLeft(exam),16,colors.red,true).apply{layoutParams.width=-2}
            tap{play(exam)}
        }
    } else p.practice?.let {s->
        link("Continue  ·  ${s.title}","Question ${s.index+1} of ${s.ids.size}",21){play(s)}
    }
    val phase=when(task) {
        is PlanDay.Chapter -> "${topics.first()} – ${topics.last()}"
        is PlanDay.Paper -> "${p.minutes} min"
        PlanDay.Recall -> "15 min"
        else -> "Revision"
    }
    val stage=when {
        today<firstDay -> "PREVIEW"
        today>firstDay.plusDays(roadmap.lastIndex.toLong()) -> "PLAN ENDED"
        else -> "DAY ${day.toString().padStart(2,'0')} / ${roadmap.size}"
    }
    hero(0,"$stage     •     ${date.uppercase()}",task.title,
        "$phase  ·  Target ${targetLabel(p.target)}", "${task.action}   →"){planAction(task)}
    if(task!=PlanDay.Recall)body.box(true,colors.surface,pad=14,gap=11){
        addView(Dial(this@home,answers.coerceAtMost(p.dailyGoal),p.dailyGoal,colors),dp(46),dp(46))
        space(11)
        box(weight=1f) {
            label(if(answers>=p.dailyGoal)"Goal reached" else "Daily goal",15,bold=true)
            label("$answers / ${p.dailyGoal} attempts",13,colors.soft,gap=3)
        }
        box(weight=1f) {
            label(if(answers>0)"${100*hits/answers}%" else "—",17,colors.ink,true,center=true)
            label("Accuracy",12,colors.soft,gap=2,center=true)
        }
        icon(10,colors.soft,17)
        contentDescription="$answers of ${p.dailyGoal} attempts, $hits correct. View progress"
        tap {mainTab(4)}
    }
    body.box(true,gap=12) {
        fun quick(glyph:Int,tint:Int,title:String,go:()->Unit) {
            box(fill=colors.pastel(tint),weight=1f) {
                pad(3,12)
                icon(glyph,colors.tint(tint),24)
                val t=label(title,13,colors.tint(tint),true,gap=8,center=true)
                // Both the illustrated area and its caption activate the shortcut.
                t.setOnClickListener{go()}
                t.isFocusable=false;t.importantForAccessibility=android.view.View.IMPORTANT_FOR_ACCESSIBILITY_NO
                contentDescription=title;tap(go)
            }
        }
        quick(12,1,"5 quick MCQs"){mixed()}
        space(8)
        quick(13,3,"Flash recall"){start("Flash recall",study.session(cards.filter{it.kind=="Concept"},6,now),true)}
        space(8)
        quick(if(due.isEmpty())5 else 2,2,if(due.isEmpty())"Build a set" else "${due.size} due"){
            if(due.isEmpty())builder() else start("Due now",due.take(10))
        }
    }
    section(if(topics.isNotEmpty())"Today’s lessons" else "Today’s plan","${roadmap.size}-day plan"){openPlan()}
    planDetails(task)
    if(topics.isNotEmpty())body.box(fill=colors.surface){
        topics.forEachIndexed { i,t->
            val lesson=study.bank.topics.getValue(t)
            val (seen,_,all)=study.progress(study.topic(t))
            if(i>0)addView(android.view.View(context).apply{setBackgroundColor(colors.line)},LinearLayout.LayoutParams(-1,dp(1)).apply{marginStart=dp(68);marginEnd=dp(14)})
            box(true,pad=13){
                label(t,14,if(seen==all)colors.green else colors.teal,true,center=true).apply {
                    layoutParams.width=dp(44);minHeight=dp(42);background=shape(if(seen==all)colors.mint else colors.wash,0,13)
                }
                space(12)
                box(weight=1f) {
                    label(lesson.title,15,bold=true)
                    label(if(seen==0)lesson.guide.name else "$seen of $all methods tried",13,colors.soft,gap=3)
                    if(seen>0)track(100*seen/all,colors.green,h=4)
                }
                space(8);icon(if(seen==all)16 else 10,if(seen==all)colors.green else colors.soft,16)
                tap{open{detail(t)}}
            }
        }
    }
    if(task==PlanDay.Recall) {
        link("Memory cues","Open your review collections",8,2){mainTab(2)}
        return
    }
    paceCard()
    section("More practice")
    study.weak().firstOrNull()?.let {weak->
        link("Focus on ${study.bank.topics.getValue(weak).title}",percent(study.topic(weak)),33,4){practice("Focus $weak",study.topic(weak),5)}
    }
    link("Check your baseline","20 questions  ·  24 minutes",19,1){mainTab(3)}
    link("Build a practice set","Choose chapters, type and length",5,3){builder()}
    link("Field notes","Rules and worked examples",1,2){open{notebook()}}
}
