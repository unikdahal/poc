package np.abhyas

import android.app.AlertDialog
import android.graphics.Color
import android.view.Gravity
import android.widget.LinearLayout
import android.widget.Space
import java.time.format.DateTimeFormatter
import java.util.Locale

private fun MainActivity.statRow(vararg pairs:Pair<String,String>) {
    body.box(true,colors.surface,colors.line,12,10) {
        pairs.forEachIndexed { i,(number,description)->
            if(i>0) addView(android.view.View(this@statRow).apply {setBackgroundColor(colors.line)},dp(1),dp(38))
            box(weight=1f){
                label(number,20,colors.ink,true,center=true)
                label(description,12,colors.soft,gap=1,center=true)
            }
        }
    }
}

internal fun MainActivity.insights() {
    heading("Your study record","Progress")
    val (tried,retained,total)=study.progress(cards)
    val full=p.mocks.filter{it.full}
    val due=study.due(now)
    val streak=streak()
    statRow("$streak" to "Day streak","$tried" to "Tried","$retained" to "Retained")
    body.box(fill=colors.surface,stroke=colors.line,pad=16,gap=12){
        label("Last 7 days",18,bold=true)
        val days=(6 downTo 0).map{today.minusDays(it.toLong())}
        val max=maxOf(p.dailyGoal,days.maxOf {p.daily[it.toString()]?:0})
        box(true,gap=12){
            days.forEach {date->
                val count=p.daily[date.toString()]?:0
                val right=p.dailyHits[date.toString()]?:0
                val height=90*count/max
                val correct=90*right/max
                box(weight=1f) {
                    gravity=Gravity.CENTER_HORIZONTAL
                    label(count.toString(),12,colors.soft,center=true)
                    addView(Space(context),1,dp(94-height))
                    fun bar(h:Int,color:Int) {
                        if(h>0)addView(android.view.View(context).apply {background=shape(color,0,4)},dp(19),dp(h))
                    }
                    bar(height-correct,colors.apricot)
                    bar(maxOf(2,correct),if(correct==0)colors.line else colors.teal)
                    label(date.dayOfWeek.name.take(2),11,colors.soft,true,gap=6,center=true)
                    contentDescription="$date, $right correct of $count"
                }
            }
        }
        label("Blue · correct      Orange · missed",13,colors.soft,gap=9)
    }
    body.kicker("Learning depth")
    body.box(fill=colors.surface,stroke=colors.line,pad=16,gap=9){
        label("$tried / $total methods tried",16,bold=true)
        meter(100*tried/total)
        label("$retained retained on spaced reviews",16,bold=true,gap=12)
        meter(100*retained/total)
        label("Number variants count once. Retained means two confident recalls at a scheduled interval and no unresolved misses for the method.",14,colors.soft,gap=8)
        val attempts=p.records.values
        if(attempts.isNotEmpty())label("First try without help   ·   ${100*attempts.count{it.firstHit}/attempts.size}%",15,colors.teal,true,10)
    }
    body.button("Syllabus coverage",false){open{coverage()}}
    if(due.isNotEmpty())body.button("Review ${minOf(12,due.size)} due now"){start("Due review",due.take(12))}
    body.kicker("Exam target   ·   ${p.target} / 100")
    if(full.isEmpty())body.tile("No full papers yet","Take a timed paper to track your scores separately from practice."){mainTab(3)}
    else {
        val average=full.take(3).map{it.score}.average().toInt()
        statRow("${full.first().score}" to "Latest","$average" to "Recent mean","${full.maxOf{it.score}}" to "Best")
        body.box(fill=colors.surface,stroke=colors.line,pad=16,gap=9) {
            label("Mean of the latest ${minOf(3,full.size)} full papers. ${if(average>=p.target)"Target met on average." else "${p.target-average} more points to target."}",14,colors.soft)
            full.take(5).forEach {s->
                label("${date(s.finished)}     ${s.score}/100",15,bold=true,gap=10)
                meter(s.score)
            }
        }
    }
    body.kicker("Mistake patterns")
    if(p.mistakes.isEmpty())caption("Tag the cause after a missed answer. Each tagged question will appear here.")
    p.mistakes.entries.groupBy{it.value}.toList().sortedByDescending{it.second.size}.forEach{(reason,items)->
        val list=items.map{study.byId.getValue(it.key)}
        body.tile(reason,"${list.size} tagged   ·   ${percent(list)}"){practice(reason,list,10)}
    }
    section("By chapter")
    chaptersList(true)
    if(p.history.isNotEmpty())body.kicker("Recent practice")
    p.history.take(15).forEach{s->body.tile("${s.score} / ${s.ids.size}   ·   ${s.title}",date(s.finished)){open{summary(s)}}}
}

internal fun MainActivity.resultStats(s:Session) {
    statRow("${s.score*100/s.ids.size}%" to "Score","${s.duration/1000/maxOf(1,s.elapsed.size)}s" to "Avg. active","${s.flags.size+s.unsure.size}" to "Uncertain")
    val errors=s.ids.filter{s.picks[it]!=0}
    if(errors.isNotEmpty()){
        val worst=errors.groupingBy{study.byId.getValue(it).topic}.eachCount().maxBy{it.value}.key
        val title=study.bank.topics.getValue(worst).title
        body.tile("Revisit $worst  ·  $title","Study the approach before your next attempt."){open{detail(worst)}}
    }
    if(s.mock && s.full)caption(if(s.score>=p.target)"You met your ${p.target}-point target." else "${p.target-s.score} points to reach your target of ${p.target}.")
}

internal fun MainActivity.builder() {
    val selected=mutableSetOf<Int>()
    var count=10;var mode="Adaptive";var type="All"
    open {
        heading("Custom practice","Build a set")
        val types=listOf("All","Concept","Case","Numerical","Code","Diagram")
        val modes=listOf("Adaptive","Unseen","Missed","Saved","Foundation","Applied")
        val eligible=cards.filter {c->
            (selected.isEmpty() || c.chapter in selected) && (type=="All" || c.kind==type) && when(mode){
                "Unseen"->c.id !in p.records
                "Missed"->p.records[c.id]?.missed==true
                "Saved"->c.id in p.saved
                "Foundation"->c.kind=="Concept"
                "Applied"->c.kind!="Concept"
                else->true
            }
        }
        choices("Question pool",modes,mode){mode=it}
        choices("Type",types,type){type=it}
        section("Set length")
        body.box(true) {
            listOf(5,10,20,40).forEachIndexed{i,n->
                if(i>0)space(6)
                button("$n",n==count,1f){count=n;redraw()}
            }
        }
        body.kicker(if(selected.isEmpty())"All chapters" else if(selected.size==1)"1 chapter selected" else "${selected.size} chapters selected")
        caption("Leave every chapter unchecked to include all.")
        chapters.forEachIndexed {i,title->
            val on=i+1 in selected
            body.box(true,if(on)colors.wash else colors.surface,pad=12,gap=6){
                icon(subjectIcons[i],colors.tint(i+1))
                space(12)
                label(title,15,bold=true,weight=1f)
                if(on)icon(16,colors.teal)
                isSelected=on
                tap{if(!selected.add(i+1))selected.remove(i+1);redraw()}
            }
        }
        val n=minOf(count,eligible.distinctBy{it.family}.size)
        foot.pad(14,9)
        if(n>0)foot.button("Start $n questions",gap=0){practice("Custom · $mode",eligible,count)}
        else foot.label("No matches. Change a filter.",15,colors.red,true,center=true)
    }
}
