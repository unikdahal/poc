package np.abhyas

import android.view.Gravity
import android.view.View
import android.widget.LinearLayout
import android.widget.Space
import java.time.format.DateTimeFormatter
import java.util.Locale

internal fun MainActivity.activityChart() {
    val days=(6 downTo 0).map{today.minusDays(it.toLong())}
    val tries=days.map{p.daily[it.toString()]?:0}
    val hits=days.map{p.dailyHits[it.toString()]?:0}
    val max=maxOf(p.dailyGoal,tries.max())
    body.box(fill=colors.surface,pad=17,gap=15){
        box(true) {
            label("Last 7 days",18,bold=true,weight=1f)
            icon(34,colors.amber,20)
            space(5)
            label("${streak()} day streak",13,colors.amber,true).layoutParams.width=-2
        }
        val total=tries.sum()
        label(if(total==0)"Answer a question to start your chart." else "$total attempts   ·   ${100*hits.sum()/total}% correct",14,colors.soft,gap=6)
        val columns=mutableListOf<LinearLayout>()
        val chart=box(true,gap=12)
        val summary=label("",13,colors.soft,true,gap=12,center=true)
        fun select(i:Int) {
            columns.forEachIndexed{j,v->
                v.isSelected=i==j
                v.background=shape(if(i==j)colors.wash else colors.surface,0,12)
            }
            val date=days[i].format(DateTimeFormatter.ofPattern("d MMM",Locale.ENGLISH))
            summary.text="$date    ·    ${hits[i]} correct    ·    ${tries[i]-hits[i]} missed"
        }
        days.forEachIndexed{i,day->
            val count=tries[i]
            val right=hits[i]
            val height=if(count==0)0 else maxOf(3,90*count/max)
            val correct=if(count==0)0 else height*right/count
            columns+=chart.box(weight=1f) {
                gravity=Gravity.CENTER_HORIZONTAL;pad(0,9)
                label(count.toString(),12,colors.ink,true,center=true)
                addView(Space(context),1,dp(9))
                fun bar(h:Int,color:Int) {
                    if(h>0)addView(View(context).apply{background=shape(color,0,5)},dp(15),dp(h))
                }
                bar(90-height,colors.line)
                bar(height-correct,colors.apricot)
                bar(correct,colors.primary)
                label(day.dayOfWeek.name.take(2),11,colors.soft,true,gap=7,center=true)
                contentDescription="$day, $right correct of $count attempts"
                isFocusable=true
                setOnClickListener{select(i)}
            }
        }
        select(6)
        box(true,gap=11) {
            gravity=Gravity.CENTER
            for((title,tint) in listOf("Correct" to colors.primary,"Missed" to colors.apricot)) {
                space(8)
                addView(View(context).apply {background=shape(tint,0,8)},dp(9),dp(9))
                space(5);label(title,12,colors.soft).layoutParams.width=-2
            }
        }
    }
}
