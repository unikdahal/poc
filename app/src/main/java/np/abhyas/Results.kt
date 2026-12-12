package np.abhyas

import android.view.Gravity
import android.view.View
import android.widget.LinearLayout

internal fun MainActivity.summary(s:Session) {
    heading(s.title,if(s.mock)"Paper results" else "Practice complete")
    val retry=s.retry
    val gaps=if(s.mock)"${s.blanks} blank" else "${s.picks.values.count{it<0}} revealed"
    val uncertainty=(s.flags+s.unsure).size
    body.box(true,colors.surface,pad=16,gap=15) {
        val dial=Dial(context,s.score,s.ids.size,colors)
        dial.contentDescription="${100*s.score/s.ids.size} percent"
        addView(dial,dp(78),dp(78))
        space(17)
        box(weight=1f){
            label("${s.score} / ${s.ids.size} correct",20,bold=true)
            label("$gaps   ·   ${retry.size} to revisit",14,colors.soft,gap=5)
            label(date(s.finished),13,colors.soft,gap=5)
        }
    }
    val incorrect=s.picks.values.count{it>0}
    statRow("$incorrect" to "Incorrect","$uncertainty" to "Uncertain","${s.duration/1000/maxOf(1,s.elapsed.size)}s" to "Avg. active")
    if(s.full)caption(if(s.score>=p.target)"Target of ${p.target} reached." else "${p.target-s.score} marks to your ${p.target}-point target.")
    section("Answer review")
    val filters=linkedMapOf("Revisit" to retry,"All" to s.ids,"Flagged" to s.ids.filter{it in s.flags || it in s.unsure},
        (if(s.mock)"Blanks" else "Revealed") to s.ids.filter{(s.picks[it]?:-1)<0})
    val filtersShown=filters.filterValues{it.isNotEmpty()}
    filtersShown.entries.chunked(2).forEach{row->
        body.box(true,gap=8) {
            row.forEachIndexed{i,(title,ids)->
                if(i>0)space(8)
                button("$title  ·  ${ids.size}",title=="Revisit" || retry.isEmpty() && title=="All",1f,0){
                    resultsList(s,title,ids)
                }
            }
        }
    }
    val errors=s.ids.filter{(s.picks[it]?:0)!=0}
    if(errors.isNotEmpty()){
        val worst=errors.groupingBy{study.byId.getValue(it).topic}.eachCount().maxBy{it.value}.key
        section("Focus next")
        link(study.bank.topics.getValue(worst).title,"Section $worst  ·  Review lesson",1,3){open{detail(worst)}}
    }
    section("By chapter")
    val groups=s.ids.groupBy {study.byId.getValue(it).chapter}
    body.box(fill=colors.surface,pad=14,gap=8){
        groups.toSortedMap().forEach { (i,ids)->
            val hit=ids.count{s.picks[it]==0}
            box {
                pad(1,10)
                box(true){
                    label(chapters[i-1],14,bold=true,weight=1f)
                    space(6)
                    label("$hit / ${ids.size}",14,colors.teal,true).layoutParams.width=-2
                }
                track(100*hit/ids.size,if(hit*2<ids.size)colors.apricot else colors.green)
                tap{resultsList(s,chapters[i-1],ids)}
            }
        }
    }
    foot.pad(16,10)
    if(retry.isNotEmpty())foot.button("Retry missed & uncertain",gap=0){start("Corrections",retry.map{study.byId.getValue(it)})}
    else foot.button("Back to Today",gap=0){mainTab(0)}
}

private fun MainActivity.resultsList(s:Session,title:String,ids:List<String>) {
    open{
        heading(s.title,title)
        caption("${ids.size} questions   ·   Tap to see the explanation")
        ids.forEachIndexed {index,id->
            val c=study.byId.getValue(id)
            val k=s.picks[id]?:-1
            val name=when(k){-1->if(s.mock)"Blank" else "Revealed";0->"Correct";else->"Incorrect"}
            val tint=when(k){-1->1;0->2;else->4}
            val marker=if(id in s.flags || id in s.unsure)"   ·   Uncertain" else ""
            val duration=s.elapsed[id]?.let{"   ·   ${it/1000}s"}.orEmpty()
            link("Q${s.ids.indexOf(id)+1}   $name$marker$duration",c.stem.substringAfterLast("\n\n"),when(k){0->16;-1->19;else->17},tint){
                inspect(s,ids,index)
            }
        }
    }
}

private fun MainActivity.inspect(s:Session,ids:List<String>,start:Int) {
    var current=start
    open {
        val c=study.byId.getValue(ids[current])
        heading("Q${s.ids.indexOf(c.id)+1}    ·    Section ${c.topic}",study.bank.topics.getValue(c.topic).title)
        prompt(c)
        visual(c)
        explained(c,s,false)
        body.button(if(c.id in p.saved)"Remove from saved" else "Save for later",false){
            if(!p.saved.add(c.id))p.saved.remove(c.id)
            save();redraw()
        }
        body.button("Review the lesson",false){open{detail(c.topic)}}
        foot.pad(14,10)
        foot.box(true) {
            if(current>0)button("Previous",false,1f,0){current--;render()}
            label("${current+1} / ${ids.size}",14,colors.soft,true,weight=1f,center=true)
            if(current<ids.lastIndex)button("Next",true,1f,0){current++;render()}
            else button("Done",true,1f,0){back()}
        }
    }
}
